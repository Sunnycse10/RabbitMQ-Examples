using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

if (args.Length < 1)
{
    Console.Error.WriteLine("Usage : {0} [info][warning][error]", Environment.GetCommandLineArgs()[0]);
    Console.WriteLine("Press [Enter] to exit!");
    Console.ReadLine();
    Environment.ExitCode = 1;
    return;
}

var factory = new ConnectionFactory { HostName = "localhost" };
var connection = await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();

string exchangeName = "logs_topic";
await channel.ExchangeDeclareAsync(exchange: exchangeName, type: ExchangeType.Topic);

string queueName = "user_queue";
await channel.QueueDeclareAsync(queue: queueName, durable: false, autoDelete: false, exclusive: false, arguments: null);
foreach(string? s in args)
{
    await channel.QueueBindAsync(queue: queueName, exchange: exchangeName, routingKey: s);
}


var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (sender, args) =>
{
    byte[] body = args.Body.ToArray();
    string message = Encoding.UTF8.GetString(body);
    var routingKey = args.RoutingKey;
    await channel.BasicAckAsync(deliveryTag: args.DeliveryTag, multiple: false);
    Console.WriteLine($"--> binding type {routingKey} and data : {message}");
};

await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer);
Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();