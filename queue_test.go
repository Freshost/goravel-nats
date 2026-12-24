package goravelnats

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/goravel/framework/contracts/queue"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type testRegistry struct{ queue.JobStorer }

func (testRegistry) Get(string) (queue.Job, error) { return testJob{}, nil }

type retryJob struct{ testJob }

func (retryJob) RedeliveryDelay(queue.Task) (time.Duration, error) { return 10 * time.Millisecond, nil }

type testJob struct{}

func (testJob) Signature() string   { return "cleanup" }
func (testJob) Handle(...any) error { return nil }

func TestQueueRetry(t *testing.T) {
	url := os.Getenv("NATS_TEST_URL")
	if url == "" {
		t.Skip("requires JetStream")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	name := "test_" + nats.NewInbox()[7:]
	prefix := "jobs." + name
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{prefix + ".*"}, Retention: jetstream.WorkQueuePolicy})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(ctx, name)
	_, err = stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "cleanup", FilterSubject: prefix + ".cleanup", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	q := NewQueue(js, name, prefix, testRegistry{})
	task := queue.Task{UUID: "same", ChainJob: queue.ChainJob{Job: testJob{}, Args: []queue.Arg{{Type: "string", Value: "id"}}}}
	if err := q.Push(task, "cleanup"); err != nil {
		t.Fatal(err)
	}
	ack, err := q.PublishWithAck(ctx, task, "cleanup")
	if err != nil || !ack.Duplicate || ack.Sequence != 1 {
		t.Fatalf("duplicate publication: %v %v", ack, err)
	}
	job, err := q.Pop("cleanup")
	if err != nil {
		t.Fatal(err)
	}
	job.(*Reservation).task.Job = retryJob{}
	if err := job.Delete(); err != nil {
		t.Fatal(err)
	}
	job, err = q.Pop("cleanup")
	if err != nil {
		t.Fatal(err)
	}
	if job.Task().UUID != "same" || job.Task().Args[0].Value != "id" {
		t.Fatal("task changed")
	}
	if err := job.Delete(); err != nil {
		t.Fatal(err)
	}
	jobs, err := q.Receive(ctx, "cleanup", 1)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("expected empty queue: %v %d", err, len(jobs))
	}
}
