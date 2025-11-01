using System.Reflection.Metadata.Ecma335;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

if (args.Length < 1)
{
    Console.WriteLine("Usage {0}: [info] [warning] [error]", Environment.GetCommandLineArgs()[0]);
    Console.WriteLine("Press [Enter] to exit");
    Console.ReadLine();
    Environment.ExitCode = 1;
    return;
}

var factory = new ConnectionFactory { HostName = "localhost" };
var connection = await factory.CreateConnectionAsync();
var channel = await connection.CreateChannelAsync();

string exchangeName = "logs_direct";
await channel.ExchangeDeclareAsync(exchange: exchangeName, type: ExchangeType.Direct);

string queueName = "logs_console";
await channel.QueueDeclareAsync(queue: queueName, durable: false, exclusive: false, autoDelete: false, arguments: null);
foreach(string?s in args)
{
    await channel.QueueBindAsync(queue: queueName, exchange: exchangeName, routingKey: s);
}
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += (sender, args) =>
{
    byte[] body = args.Body.ToArray();
    var message = Encoding.UTF8.GetString(body);
    var routingKey = args.RoutingKey;
    Console.WriteLine($"--> log type {routingKey} and message : {message}");
    return Task.CompletedTask;
};

await channel.BasicConsumeAsync(queue:queueName, autoAck: true, consumer: consumer);
Console.ReadLine();
await channel.CloseAsync();
await connection.CloseAsync();
