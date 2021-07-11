
# Using go-mongo-streams with GQLgen

Go Mongo Streams was created to work with Graphql Subscriptions, it has been tested with Gqlgen (a schema first grapqhl server )

For more details on GQLgen refer to this [link](https://gqlgen.com/getting-started/).

To implement Subscriptions with GQLgen and Go Mongo Streams, follow the below steps.

###### 1 ) Create a Subscription type in graphql schema

     `type Subscription{
          todo(id: ID!): Todo
      }`
###### 2 ) Run gql gengenerate
      `go run github.com/99designs/gqlgen generate`

    Running gqlgen generate would create a new resolver for subscription which takes an id as input and returns a Todo channel as output.

   ` func (r *subscriptionResolver) Todo(ctx context.Context, id string) (<-chan  *model.Todo, error) {}`

###### 3 ) Implement the Subscriber interface:
To subscribe to the publisher, you need a Struct that implements the Subscriber interface. And this allows the publisher to call the "OnEvent" function of the subscriber interface when there is a new event.

```go
type ToDoSubscriber struct {
	channel chan *ToDo
}

func (t *ToDoSubscriber ) OnEvent(data interface{}) error {
	var todo = Todo {}
	bsonBytes, err := bson.Marshal(data)
	if err != nil {
		log.Println(err.Error())
	}
	err = bson.Unmarshal(bsonBytes, &todo)
	if err != nil {
		log.Println(err.Error())
	}
	t.channel <- &todo 
	return nil
}
```
###### 4 ) Implement the todo subscription resolver:
```go
func (r *subscriptionResolver) ToDo(ctx context.Context, id string) (<-chan *model.ToDo, error) {
var collection = database.Instance.Collection("todos")
	tid, err := primitive.ObjectIDFromHex(id)
	if err != nil {
		return nil, err
	}

	matchID := bson.D{
		{"$match", bson.M{"fullDocument._id": tid}},
	}

	pipeline := mongo.Pipeline{matchID}

	toDoChannel := make(chan *model.ToDo)
	var toDoSubscriber gomongostreams.Subscriber = &ToDoSubscriber {
		channel: toDoChannel,
	}

	publisher, err := subscriptionManager.GetPublisher(collection, pipeline)

	if err != nil {
		return nil, err
	}

	publisher.Subscribe(ctx, &toDoSubscriber )
	return toDoChannel, nil
}
```
