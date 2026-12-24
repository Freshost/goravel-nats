package goravelnats

import (
	"context"
	"errors"
	"regexp"
	"time"

	"github.com/goravel/framework/contracts/queue"
	frameworkerrors "github.com/goravel/framework/errors"
	"github.com/goravel/framework/foundation/json"
	"github.com/goravel/framework/queue/utils"
	"github.com/nats-io/nats.go/jetstream"
)

var queueName = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

var _ queue.Driver = (*Queue)(nil)
var _ queue.DriverWithReceive = (*Queue)(nil)

// Queue uses a pre-provisioned stream and a durable pull consumer named
// after each queue. Producers do not need consumer-management permissions.
type Queue struct {
	js             jetstream.JetStream
	stream, prefix string
	jobs           queue.JobStorer
}

func NewQueue(js jetstream.JetStream, stream, prefix string, jobs queue.JobStorer) *Queue {
	return &Queue{js: js, stream: stream, prefix: prefix, jobs: jobs}
}

func (*Queue) Driver() string { return "nats" }

func (q *Queue) Push(task queue.Task, name string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return q.Publish(ctx, task, name)
}

func (q *Queue) Publish(ctx context.Context, task queue.Task, name string) error {
	_, err := q.PublishWithAck(ctx, task, name)
	return err
}

// PublishWithAck exposes the stream sequence for durable outbox reconciliation.
func (q *Queue) PublishWithAck(ctx context.Context, task queue.Task, name string) (*jetstream.PubAck, error) {
	if task.Job == nil || task.UUID == "" || name == "" || !queueName.MatchString(name) {
		return nil, errors.New("invalid queue task")
	}
	payload, err := utils.TaskToJson(task, json.New())
	if err != nil {
		return nil, err
	}
	return q.js.Publish(ctx, q.prefix+"."+name, []byte(payload), jetstream.WithExpectStream(q.stream), jetstream.WithMsgID(name+":"+task.UUID))
}

type Reservation struct {
	message jetstream.Msg
	task    queue.Task
}

func (r *Reservation) Task() queue.Task { return r.task }

// Settlement lets a job verify its durable outcome because Goravel calls
// Delete after both success and failure. An error leaves the delivery unacked.
type Settlement interface {
	RedeliveryDelay(queue.Task) (time.Duration, error)
}

func (r *Reservation) Delete() error {
	if job, ok := r.task.Job.(Settlement); ok {
		delay, err := job.RedeliveryDelay(r.task)
		if err != nil {
			return err
		}
		if delay > 0 {
			return r.Retry(delay)
		}
	}
	return r.message.Ack()
}
func (r *Reservation) Retry(delay time.Duration) error { return r.message.NakWithDelay(delay) }
func (r *Reservation) InProgress() error               { return r.message.InProgress() }

func (q *Queue) Pop(name string) (queue.ReservedJob, error) {
	jobs, err := q.Receive(context.Background(), name, 1)
	if err != nil {
		return nil, err
	}
	if len(jobs) == 0 {
		return nil, frameworkerrors.QueueDriverNoJobFound.Args(name)
	}
	return jobs[0], nil
}

func (q *Queue) Receive(ctx context.Context, name string, count int) ([]queue.ReservedJob, error) {
	if count <= 0 || q.jobs == nil {
		return nil, errors.New("queue consumer requires a job registry and positive count")
	}
	consumer, err := q.js.Consumer(ctx, q.stream, name)
	if err != nil {
		return nil, err
	}
	wait := time.Second
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline))
	}
	if wait <= 0 {
		return nil, nil
	}
	batch, err := consumer.Fetch(count, jetstream.FetchMaxWait(wait))
	if err != nil {
		return nil, err
	}
	var jobs []queue.ReservedJob
	for msg := range batch.Messages() {
		if msg.Subject() != q.prefix+"."+name {
			return nil, errors.New("unexpected queue subject")
		}
		task, err := utils.JsonToTask(string(msg.Data()), q.jobs, json.New())
		if err != nil {
			return nil, err
		}
		if delay := time.Until(task.Delay); delay > 0 {
			if err := msg.NakWithDelay(delay); err != nil {
				return nil, err
			}
			continue
		}
		// The broker already waited for this deadline. Goravel sleeps for the
		// absolute difference even when a deadline is in the past.
		task.Delay = time.Time{}
		jobs = append(jobs, &Reservation{message: msg, task: task})
	}
	return jobs, batch.Error()
}
