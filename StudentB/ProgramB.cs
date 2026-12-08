using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Xml.Linq;

// set up
const string hostName = "murabbitmq.ghhsdadqfycscha9.northcentralus.azurecontainer.io";

const int port = 5672;

const string step2Exchange = "STEP2_WORK_EXCHANGE";

const string studentAPawprint = "arwhw";
const string studentBPawprint = "mrch6c";

string username = "mrch6c";
string password = "mrch6c";

string step1Queue = "mrch6c_STEP1";

// test mode
if (args.Length > 0 && args[0] == "--test")
{
    Console.WriteLine("Testing 15: ");
    string testMessage = """
    <Factorial>
    <RequestID>test1</RequestID>
    <Operand>15</Operand>
    </Factorial>
    """;

    Console.WriteLine(ProcessMessage(testMessage));
    Console.WriteLine("Expected: 1307674368000");

    Console.WriteLine("Testing 0: ");
    Console.WriteLine(ProcessMessage("""
    <Factorial>
    <RequestID>test2</RequestID>
    <Operand>0</Operand>
    </Factorial>
    """));
    Console.WriteLine("Expected: 1");

    Console.WriteLine("Testing 30: ");
    Console.WriteLine(ProcessMessage("""
    <Factorial>
    <RequestID>test3</RequestID>
    <Operand>30</Operand>
    </Factorial>
    """));
    Console.WriteLine("Expected: 265252859812191058636308480000000");

    return;

}

//rabbit mq
try
{
    var factory = new ConnectionFactory()
    {
        HostName = hostName,
        Port = port,
        UserName = username,
        Password = password
    };

    using var connection = await factory.CreateConnectionAsync();
    using var channel = await connection.CreateChannelAsync();

    await channel.BasicQosAsync(0, 1, false);

    var consumer = new AsyncEventingBasicConsumer(channel);
    consumer.ReceivedAsync += async (model, ea) =>
    {
        var body = ea.Body.ToArray();
        var message = Encoding.UTF8.GetString(body);
        Console.WriteLine("Received message: " + message);

        try
        {
            var response = ProcessMessage(message);
            Console.WriteLine("Processed response: " + response);
            await channel.BasicPublishAsync(step2Exchange, "", Encoding.UTF8.GetBytes(response));
            await channel.BasicAckAsync(ea.DeliveryTag, false);
        }
        catch (Exception ex)
        {
            Console.WriteLine("An error occurred while processing message: " + ex.Message);
            await channel.BasicNackAsync(ea.DeliveryTag, false, false);
        }
    };

    await channel.BasicConsumeAsync(step1Queue, false, consumer);
    Console.WriteLine("Waiting for messages...");
    Console.ReadLine();
} catch (Exception ex)
{
    Console.WriteLine("An error occurred: " + ex.Message);
}








//helpers
static string ProcessMessage(string message)
{
    XDocument doc = XDocument.Parse(message);

    XElement? root = doc.Root;
    if (root == null)
        throw new Exception("Root element is missing");

    if (root.Name != "Factorial")
        throw new Exception("Root element is not Factorial");


    string requestID = root.Element("RequestID")?.Value 
        ?? throw new Exception("RequestID element is missing"); 
    
    string operand = root.Element("Operand")?.Value 
        ?? throw new Exception("Operand element is missing");

    BigInteger n = BigInteger.Parse(operand.ToString());

    if (n < 0)
        throw new Exception("Operand must be non-negative");

    BigInteger result = Factorial((int)n);

    XElement output = new XElement("Output",
        new XElement("RequestID", requestID),
        new XElement("Result", result),
        new XElement("StudentA", studentAPawprint),
        new XElement("StudentB", studentBPawprint)
    );

    return result.ToString();
}

static BigInteger Factorial(int n)
{
    BigInteger result = BigInteger.One;
    for (int i = 2; i <= n; i++)
    {
        result *= i;
    }
    return result;
}