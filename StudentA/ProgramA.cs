
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Xml.Linq;

const string hostName =
    "murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io";

const int port = 5762;

const string step1Exchange = "STEP1_WORK_EXCHANGE";

// TESTING MODE
if (args.Length > 0 && args[0] == "--test")
{
    Console.WriteLine("Testing Addition:");

    string addMessage = """
    <Add>
        <RequestID>99999</RequestID>
        <Operand>25</Operand>
        <Operand>35</Operand>
    </Add>
    """;

    Console.WriteLine(ProcessMessage(addMessage));

    Console.WriteLine("\nTesting Multiplication:");

    string multiplyMessage = """
    <Multiply>
        <RequestID>67890</RequestID>
        <Operand>2</Operand>
        <Operand>10</Operand>
    </Multiply>
    """;

    Console.WriteLine(ProcessMessage(multiplyMessage));

    return;
}

// Student pawprints
string myPawprint = "arwhw";
string studentBPawprint = "mrch6c";

// RabbitMQ credentials
string username = "guest";
string password = "guest";

// Your personal Step 0 queue
string step0Queue = $"{myPawprint}_STEP0_QUEUE";
try
{
    var factory = new ConnectionFactory
    {
        HostName = hostName,
        Port = port,
        UserName = username,
        Password = password
    };

    Console.WriteLine("Attempting to connect...");

using var connection = await factory.CreateConnectionAsync();

Console.WriteLine("Connected to RabbitMQ.");

using var channel = await connection.CreateChannelAsync();

Console.WriteLine("RabbitMQ channel created.");
Console.WriteLine($"Listening on {step0Queue}...");

    var consumer = new AsyncEventingBasicConsumer(channel);

    consumer.ReceivedAsync += async (model, ea) =>
    {
        string input = Encoding.UTF8.GetString(ea.Body.ToArray());

        Console.WriteLine("Received:");
        Console.WriteLine(input);

        string output;

        try
        {
            output = ProcessMessage(input);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Invalid message: {ex.Message}");

            // Discard a message that cannot be processed.
            await channel.BasicNackAsync(
                ea.DeliveryTag, false, false);

            return;
        }

        try
        {
            byte[] outputBody = Encoding.UTF8.GetBytes(output);

            // Send the result to Student B.
            await channel.BasicPublishAsync(
                exchange: step1Exchange,
                routingKey: studentBPawprint,
                body: outputBody);

            // Acknowledge the original message after publishing.
            await channel.BasicAckAsync(ea.DeliveryTag, false);

            Console.WriteLine("Published:");
            Console.WriteLine(output);
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Publishing failed: {ex.Message}");

            // Requeue the original message if publishing fails.
            await channel.BasicNackAsync(
                ea.DeliveryTag, false, true);
        }
    };

    // Listen for messages without automatically acknowledging them.
    await channel.BasicConsumeAsync(
        queue: step0Queue,
        autoAck: false,
        consumer: consumer);

    Console.WriteLine("Press ENTER to stop.");
    Console.ReadLine();
}
catch (Exception ex)
{
    Console.WriteLine($"RabbitMQ error: {ex.Message}");
}

static string ProcessMessage(string xml)
{
    XDocument document = XDocument.Parse(xml);

    XElement root = document.Root
        ?? throw new Exception("Missing XML root.");

    string requestID = root.Elements()
        .FirstOrDefault(x => x.Name.LocalName == "RequestID")?.Value
        ?? throw new Exception("Missing RequestID.");

    var operands = root.Elements()
        .Where(x => x.Name.LocalName == "Operand")
        .ToArray();

    if (operands.Length != 2)
        throw new Exception("Expected two operands.");

    BigInteger num1 = BigInteger.Parse(
        operands[0].Value, CultureInfo.InvariantCulture);

    BigInteger num2 = BigInteger.Parse(
        operands[1].Value, CultureInfo.InvariantCulture);

    BigInteger result;

    switch (root.Name.LocalName)
    {
        case "Add":
            result = num1 + num2;
            break;

        case "Multiply":
            result = num1 * num2;
            break;

        default:
            throw new Exception("Unknown operation.");
    }

    // Create the XML message Student B expects.
    XElement output = new XElement("Factorial",
        new XElement("RequestID", requestID),
        new XElement("Operand", result.ToString())
    );

    return output.ToString(SaveOptions.DisableFormatting);
}
