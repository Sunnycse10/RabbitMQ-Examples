using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

var factory = new ConnectionFactory { HostName = "localhost" };
var connection =await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();

string exchangeName = "logs";
await channel.ExchangeDeclareAsync(exchange: exchangeName, type: ExchangeType.Fanout);

string queueName = "logs_file";
await channel.QueueDeclareAsync(queue: queueName, durable: false, autoDelete: false, exclusive: false, arguments: null);
await channel.QueueBindAsync(queue: queueName, exchange: exchangeName, routingKey: string.Empty);

var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, args) =>
{
    byte[] body = args.Body.ToArray();
    string message = Encoding.UTF8.GetString(body);
    Console.WriteLine(message);
};

await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer);
Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();