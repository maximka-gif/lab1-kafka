using System.Text.Json;
using Confluent.Kafka;
using Npgsql;
using Producer.Models;

const string connectionString = "Host=localhost;Port=5433;Database=distributed_db;Username=postgres;Password=password";
const string bootstrapServers = "localhost:9092";
const string topicName = "books";

var producerConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers
};

using var producer = new ProducerBuilder<int, string>(producerConfig).Build();

DateTime lastProcessedTime = DateTime.MinValue;

Console.WriteLine("[Producer] Сервіс запущено. Очікування змін у PostgreSQL...");

while (true)
{
    try
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();

        const string sql = @"
            SELECT Id, Title, Author, Price, UpdatedAt 
            FROM Books 
            WHERE UpdatedAt > @lastProcessedTime 
            ORDER BY UpdatedAt ASC;";

        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("lastProcessedTime", lastProcessedTime);

        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var book = new Book
            {
                Id = reader.GetInt32(0),
                Title = reader.GetString(1),
                Author = reader.GetString(2),
                Price = reader.GetDecimal(3),
                UpdatedAt = reader.GetDateTime(4)
            };

            string json = JsonSerializer.Serialize(book);

            var result = await producer.ProduceAsync(topicName, new Message<int, string>
            {
                Key = book.Id,
                Value = json
            });

            Console.WriteLine($"[Producer] Відправлено у Kafka (Topic: {topicName}, Offset: {result.Offset}): Key={book.Id}, Value={json}");

            if (book.UpdatedAt > lastProcessedTime)
            {
                lastProcessedTime = book.UpdatedAt;
            }
        }
    }
    catch (Exception ex)
    {
        Console.WriteLine($"[Producer] Помилка: {ex.Message}");
    }

    await Task.Delay(3000);
}
