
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

