
### Messaging Factory Setup
You need to set up the message factory first. Message factory is a factory that will have all producers and consumers (SQS, Kafka etc) from config file.

Once we have message factory then we can get producer and consumer for SQS and Kafka nad start sending messages

A sample yaml for Kafka producer
```yaml
messaging:
  enabled: true
  producers:
    internal_kafka_topic:
      type: kafka
      endpoint: "localhost:9092"
      topic: test
      concurrency: 1
      enabled: true
      properties:
        publish.message.timeout.ms: 100
        acks: 1
``` 


```golang
// exampleKafkaConfig is a container to read yaml. You can put the messaging.Configuration in your own
// config struct
type exampleKafkaConfig struct {
	Messaging messaging.Configuration `yaml:"messaging"`
}


// Read config from some file
_msgConfig := exampleKafkaConfig{}
err := serialization.ReadYamlFromString(exampleKafkaYml, &_msgConfig)
if err != nil {
	panic(err)
}

// Setup 1 - create a message factory
messageFactory := factory.NewMessagingFactory(gox.NewNoOpCrossFunction())
if err := messageFactory.Start(_msgConfig.Messaging); err != nil {
	panic(err)
}
```

#### Produce message over Kafka
This is an example to send Kafka message (the producer is the same for SQS and Kafka). Thet type is defined in the config file, so it is very easy to
move to SQS by changing the config file

```golang
// Setup 2 - Get the producer to send message
producer, err := messageFactory.GetProducer("internal_kafka_topic")
if err != nil {
	panic(err)
}

// Send message and get the result
resultCh := producer.Send(context.Background(), &messaging.Message{
	Key:     "1235",
	Payload: map[string]interface{}{"int": 10, "string": "Str"},
})
result := <-resultCh
if result.Err != nil {
	panic(result.Err)
}
fmt.Println(result.RawPayload)
```
---

### SQS full example
Config:
```yaml
messaging:
  enabled: true
  producers:
    internal_sql_topic:
      type: sqs
      topic: <SQS QUEUE URL>
      concurrency: 2
      enabled: true
  consumers:
    internal_sql_topic:
      type: sqs
      topic: <SQS QUEUE URL>
      concurrency: 2
      enabled: true
```

Code example - 
```go
package main

import (
	"context"
	_ "embed"
	"fmt"
	"github.com/devlibx/gox-base/v2"
	"github.com/devlibx/gox-base/v2/serialization"
	messaging "github.com/devlibx/gox-messaging/v2"
	"github.com/devlibx/gox-messaging/v2/factory"
	"os"
	"testing"
	"time"
)

//go:embed example_sqs_config.yaml
var exampleSqlYml string

func TestSeqEndToEndTest(t *testing.T) {
	if os.Getenv("WIKI_EXAMPLE") != "true" && false {
		t.Skip("enable it by setting WIKI_EXAMPLE=true")
	}

	// Read config from some file
	_msgConfig := exampleSqsConfig{}
	err := serialization.ReadYamlFromString(exampleSqlYml, &_msgConfig)
	if err != nil {
		panic(err)
	}

	// Setup 1 - create a message factory
	messageFactory := factory.NewMessagingFactory(gox.NewNoOpCrossFunction())
	if err := messageFactory.Start(_msgConfig.Messaging); err != nil {
		panic(err)
	}

	// Setup 2 - Get the producer to send message
	producer, err := messageFactory.GetProducer("internal_sql_topic")
	if err != nil {
		panic(err)
	}

	// Send message and get the result
	resultCh := producer.Send(context.Background(), &messaging.Message{
		Key:     "1235",
		Payload: map[string]interface{}{"int": 10, "string": "Str"},
	})
	result := <-resultCh
	if result.Err != nil {
		panic(result.Err)
	}
	fmt.Println(result.RawPayload)
	time.Sleep(time.Second)

	// Setup 2 - Get the producer to send message
	consumer, err := messageFactory.GetConsumer("internal_sql_topic")
	if err != nil {
		panic(err)
	}

	// Add a consumer function to consume messages
	_ = consumer.Process(context.Background(),
		messaging.NewSimpleConsumeFunction(gox.NewNoOpCrossFunction(),
			"some_name_for_logging",
			func(message *messaging.Message) error {
				payload, _ := message.PayloadAsString()
				fmt.Println("Got message in consumer", payload)
				return nil
			}, func(message *messaging.Message, err error) {
				fmt.Println("Got error in consumer", err)
			},
		))

	time.Sleep(2 * time.Second)

}

// exampleKafkaConfig is a container to read yaml. You can put the messaging.Configuration in your own
// config struct
type exampleSqsConfig struct {
	Messaging messaging.Configuration `yaml:"messaging"`
}
```

---
### Handle error from Kafka
This is a generic way to handle errors. In sync mode, we give you the error when Send() API call returns. This error channel is also an additional way to get the same error

This is done to handle errors in a common way in sync/async (if you switch between sync and async mode for the given topic). However, we recommend handling errors from return value in Sycn mode.

When you use Kafka in async mode, you do not get the error when you call the Send() method. To get the errors, lib gets these error reports
from the underlying lib. These errors are published to the client via the error channel.

To get the errors you can do the following:
1. Set up the error channel size. Note, the lib will send errors using this channel if the size is too small OR if you are not consuming the
error (may be error processing is slower compared to error from Kafka) then error reporting may choke. This can impact sending messages to Kafka.
We have added some level of timeouts but you can still see issues if the errors are high and error consumption/handling is slow.

Add ```error_reporting_channel_size``` to enable it.
```yaml
messaging:
  enabled: true
  producers:
    internal_kafka_topic:
      ....
      properties:
        acks: 1
        error_reporting_channel_size: 1000000
````
If you enable it by setting ```error_reporting_channel_size``` > 0 then you must do the following step (consumption of error). To disable it remove this property or set it to -1 

2. Consumption of errors
```golang
if r, ok := producer.(messaging.ErrorReporter); ok {
     go func() {
         if ch, enabled, err := r.GetErrorReport(); err == nil && enabled {
             for errorR := range ch {
                 fmt.Println(errorR.Err, errorR.RawPayload)
             }
         }
     }()
}
```

```r.GetErrorReport()``` method will give ```enabled=false``` if this producer does not support this error reporting Or if it is disabled using config. ```ev.RawPayload``` is the payload you had sent in Send call.

---


# Migration 
There are times when you may want to move from one Kafka cluster to new Kafka cluster. Or may be move from topic A to topic B in same Kafka cluster

You can use the following settings for this migration for consumers:
Here is a example where you use {kafka=localhost:9092, topic=my_topic} and now want to migrate to {kafka=abcd:9092, topic=new_topic}
``` yaml
messaging:
  enabled: true
  consumers:
    orders_processing:
       name: orders_processing
       endpoint: localhost:9092
       topic: my_topic 
       ... 
       migration_enabled: true
       migration_endpoint: abcd:9092
       migration_topic: new_topic
 ```
Migration strategy:
Follow this to avoid loss of messages during migration. Don't start to publish a new topic before step (3).
1. Setup new Kafka and new topic (you can use the old Kafka cluster and new topic also)
2. Add ```migration_*``` properties and restart you service
3. Now your service can start from both topics -> you are ready now    
4. Stop publishing old topics and start to publish new topics
   - If possible, give some time to drain old topic (not mandatory but it will be good to have)
5. [housekeeping at the end] Once you drain the old topic then you can edit back the config and use the new topic and endpoint as main and delete ```migration_*``` properties

Why do we follow this above approach -> This is to avoid coordination between the consumer and producer. You can do the setup and ask other team to switch produce whenever they have time.

NOTE
1. Migration is supported for Kafka consumers only  
2. Before you delete the old topic or Kafka cluster -> complete step (5) from above 
3. Since both topics are consumed together, you may miss the ordering of messages if you have messages for the same key in both topics
