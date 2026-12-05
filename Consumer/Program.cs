using System.Text.Json;
using Confluent.Kafka;
using Consumer.Models;
using MongoDB.Driver;

const string bootstrapServers = "localhost:9092";
const string topicName = "books";
const string mongoConnectionString = "mongodb://localhost:27017";

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "books-consumer-group",
    AutoOffsetReset = AutoOffsetReset.Earliest
};

var mongoClient = new MongoClient(mongoConnectionString);
var database = mongoClient.GetDatabase("DistributedDatabase");
var collection = database.GetCollection<Book>("Books");

using var consumer = new ConsumerBuilder<int, string>(consumerConfig).Build();
consumer.Subscribe(topicName);

Console.WriteLine($"[Consumer] Підключено до Kafka (Topic: {topicName}). Очікування повідомлень...");

try
{
    while (true)
    {
        var consumeResult = consumer.Consume();
        if (consumeResult?.Message == null) continue;

        Console.WriteLine($"[Consumer] Отримано повідомлення: Key={consumeResult.Message.Key}, Value={consumeResult.Message.Value}");

        var book = JsonSerializer.Deserialize<Book>(consumeResult.Message.Value);
        if (book == null) continue;

        var filter = Builders<Book>.Filter.Eq(b => b.Id, book.Id);
        var replaceOptions = new ReplaceOptions { IsUpsert = true };

        var updateResult = await collection.ReplaceOneAsync(filter, book, replaceOptions);

        if (updateResult.UpsertedId != null)
        {
            Console.WriteLine($"[MongoDB] INSERT: Додано новий документ з Id = {book.Id}");
        }
        else
        {
            Console.WriteLine($"[MongoDB] UPDATE: Оновлено існуючий документ з Id = {book.Id}");
        }
    }
}
catch (OperationCanceledException)
{
    consumer.Close();
}
