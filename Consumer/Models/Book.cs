using MongoDB.Bson.Serialization.Attributes;

namespace Consumer.Models;

public class Book
{
    [BsonId]
    public int Id { get; set; }
    public string Title { get; set; } = string.Empty;
    public string Author { get; set; } = string.Empty;
    public decimal Price { get; set; }
    public DateTime UpdatedAt { get; set; }
}
