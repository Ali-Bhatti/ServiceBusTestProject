using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using System.Text.Json;

namespace ServiceBusTestProject;

/// <summary>
/// Service Bus Test Project
/// 
/// This project allows you to test connectivity and messaging with Azure Service Bus.
/// 
/// SERVICE BUS ARCHITECTURE FOUND IN YOUR REPOS:
/// =============================================
/// 
/// 1. CDC Action Service (et-etrans-svc-cdcactionservice)
///    - Pattern: Topic + Subscription (with message filters)
///    - Namespace: et-servicebus-dev.servicebus.windows.net
///    - Topic: sbt-etrans-changedatacapture
///    - Subscription: sbts-ETransChangeDataExecuteActionService-DEV
///    - Uses: ServiceBusProcessor for consuming messages
///    - Purpose: Listen for database change events and execute actions
///
/// 2. Tour Processor (et-transcomm-svc-tourprocessor)
///    - Pattern: Topic + Subscription (via Azure Functions ServiceBusTrigger)
///    - Namespace: et-transcomm-servicebus-dev.servicebus.windows.net
///    - Topics: sbt-tourevent-[env], sbt-toureventattachment-[env]
///    - Subscriptions: sbs-tourevent-[env], sbs-toureventattachment-[env]
///    - Uses: Azure Functions ServiceBusTrigger for consuming messages
///
/// The Service Bus you showed (et-etrans-servicebus-dev) appears to be a newer/different namespace.
/// Check Azure Portal for its Topics/Queues to see what's already configured.
/// </summary>
class Program
{
    private const string ServiceBusConnectionString = "******";

    // Or use this existing CDC Service Bus connection (already has topics):
    // private const string ServiceBusConnectionString = "*****";

    // Topic/Queue names to test with
    private const string TopicName = "sbt-test-topic";
    private const string SubscriptionName = "sbs-test-subscription";
    private const string QueueName = "sbq-test-queue";

    static async Task Main(string[] args)
    {
        Console.WriteLine("=== Azure Service Bus Test Project ===\n");

        while (true)
        {
            Console.WriteLine("Choose an option:");
            Console.WriteLine("1. List all Topics and Subscriptions");
            Console.WriteLine("2. List all Queues");
            Console.WriteLine("3. Create a Test Topic with Subscription");
            Console.WriteLine("4. Create a Test Queue");
            Console.WriteLine("5. Send message to Topic");
            Console.WriteLine("6. Send message to Queue");
            Console.WriteLine("7. Receive messages from Subscription (Topic)");
            Console.WriteLine("8. Receive messages from Queue");
            Console.WriteLine("9. Peek messages (without removing)");
            Console.WriteLine("10. Test existing CDC Topic (sbt-etrans-changedatacapture)");
            Console.WriteLine("11. Delete test Topic/Queue");
            Console.WriteLine("0. Exit");
            Console.Write("\nYour choice: ");

            var choice = Console.ReadLine();
            Console.WriteLine();

            try
            {
                switch (choice)
                {
                    case "1":
                        await ListTopicsAndSubscriptionsAsync();
                        break;
                    case "2":
                        await ListQueuesAsync();
                        break;
                    case "3":
                        await CreateTopicWithSubscriptionAsync();
                        break;
                    case "4":
                        await CreateQueueAsync();
                        break;
                    case "5":
                        await SendMessageToTopicAsync();
                        break;
                    case "6":
                        await SendMessageToQueueAsync();
                        break;
                    case "7":
                        await ReceiveMessagesFromSubscriptionAsync();
                        break;
                    case "8":
                        await ReceiveMessagesFromQueueAsync();
                        break;
                    case "9":
                        await PeekMessagesAsync();
                        break;
                    case "10":
                        break;
                    case "11":
                        await DeleteTestEntitiesAsync();
                        break;
                    case "0":
                        Console.WriteLine("Goodbye!");
                        return;
                    default:
                        Console.WriteLine("Invalid option, try again.");
                        break;
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error: {ex.Message}");
                if (ex.Message.Contains("Unauthorized") || ex.Message.Contains("SharedAccessKey"))
                {
                    Console.WriteLine("\n*** Update the ServiceBusConnectionString with valid credentials! ***");
                }
            }
            Console.WriteLine("\n" + new string('-', 60) + "\n");
        }
    }

    static async Task ListTopicsAndSubscriptionsAsync()
    {
        Console.WriteLine("Listing Topics and Subscriptions...\n");

        var adminClient = new ServiceBusAdministrationClient(ServiceBusConnectionString);

        await foreach (var topic in adminClient.GetTopicsAsync())
        {
            var runtimeProps = await adminClient.GetTopicRuntimePropertiesAsync(topic.Name);
            Console.WriteLine($"Topic: {topic.Name}");
            Console.WriteLine($"   Status: {topic.Status}, Size: {runtimeProps.Value.SizeInBytes / 1024} KB");
            Console.WriteLine($"   Created: {runtimeProps.Value.CreatedAt}");
        }
    }

    static async Task<long> GetMessageCountAsync(ServiceBusAdministrationClient adminClient, string topicName, string subscriptionName)
    {
        var runtimeProps = await adminClient.GetSubscriptionRuntimePropertiesAsync(topicName, subscriptionName);
        return runtimeProps.Value.ActiveMessageCount;
    }

    static async Task ListQueuesAsync()
    {
        Console.WriteLine("Listing Queues...\n");

        var adminClient = new ServiceBusAdministrationClient(ServiceBusConnectionString);

        await foreach (var queue in adminClient.GetQueuesAsync())
        {
            var runtimeProps = await adminClient.GetQueueRuntimePropertiesAsync(queue.Name);
            Console.WriteLine($"Queue: {queue.Name}");
            Console.WriteLine($"   Status: {queue.Status}");
            Console.WriteLine($"   Active Messages: {runtimeProps.Value.ActiveMessageCount}");
            Console.WriteLine($"   Dead Letter Messages: {runtimeProps.Value.DeadLetterMessageCount}");
            Console.WriteLine($"   Size: {runtimeProps.Value.SizeInBytes / 1024} KB");
            Console.WriteLine();
        }
    }

    static async Task CreateTopicWithSubscriptionAsync()
    {
        Console.WriteLine($"Creating Topic: {TopicName} with Subscription: {SubscriptionName}...\n");

        var adminClient = new ServiceBusAdministrationClient(ServiceBusConnectionString);

        if (!await adminClient.TopicExistsAsync(TopicName))
        {
            await adminClient.CreateTopicAsync(new CreateTopicOptions(TopicName)
            {
                DefaultMessageTimeToLive = TimeSpan.FromDays(7),
                MaxSizeInMegabytes = 1024
            });
            Console.WriteLine($"[OK] Topic '{TopicName}' created.");
        }
        else
        {
            Console.WriteLine($"Topic '{TopicName}' already exists.");
        }

        if (!await adminClient.SubscriptionExistsAsync(TopicName, SubscriptionName))
        {
            await adminClient.CreateSubscriptionAsync(new CreateSubscriptionOptions(TopicName, SubscriptionName)
            {
                DefaultMessageTimeToLive = TimeSpan.FromDays(7),
                MaxDeliveryCount = 10
            });
            Console.WriteLine($"[OK] Subscription '{SubscriptionName}' created.");
        }
        else
        {
            Console.WriteLine($"Subscription '{SubscriptionName}' already exists.");
        }
    }

    static async Task CreateQueueAsync()
    {
        Console.WriteLine($"Creating Queue: {QueueName}...\n");

        var adminClient = new ServiceBusAdministrationClient(ServiceBusConnectionString);

        if (!await adminClient.QueueExistsAsync(QueueName))
        {
            await adminClient.CreateQueueAsync(new CreateQueueOptions(QueueName)
            {
                DefaultMessageTimeToLive = TimeSpan.FromDays(7),
                MaxSizeInMegabytes = 1024,
                MaxDeliveryCount = 10
            });
            Console.WriteLine($"[OK] Queue '{QueueName}' created.");
        }
        else
        {
            Console.WriteLine($"Queue '{QueueName}' already exists.");
        }
    }

    static async Task SendMessageToTopicAsync()
    {
        Console.Write("Enter message to send (or press Enter for default): ");
        var messageText = Console.ReadLine();

        Console.Write("Enter message type (or press Enter for default): ");
        var msgType = Console.ReadLine();
        var orderType = string.IsNullOrWhiteSpace(msgType) ? "Default" : msgType;

        string bodyToSend;
        if (string.IsNullOrWhiteSpace(messageText))
        {
            var order = new
            {
                OrderId = Guid.NewGuid().ToString(),
                Customer = new { Name = "John Doe", Email = "john.doe@example.com" },
                OrderDate = DateTime.UtcNow,
                Items = new[]
                {
                    new { ProductId = 101, Name = "Widget", Quantity = 2, Price = 19.99 },
                    new { ProductId = 202, Name = "Gadget", Quantity = 1, Price = 29.99 }
                },
                Total = 2 * 19.99 + 1 * 29.99,
                OrderType = orderType
            };

            bodyToSend = JsonSerializer.Serialize(order, new JsonSerializerOptions { WriteIndented = true });
            Console.WriteLine("[INFO] Sending sample ORDER JSON:");
            Console.WriteLine(bodyToSend);
        }
        else
        {
            bodyToSend = messageText;
        }

        Console.WriteLine($"Sending message to Topic: {TopicName}...\n");

        await using var client = new ServiceBusClient(ServiceBusConnectionString);
        await using var sender = client.CreateSender(TopicName);

        var message = new ServiceBusMessage(bodyToSend)
        {
            MessageId = Guid.NewGuid().ToString(),
            ContentType = "application/json",
            Subject = "Test Message"
        };

        message.ApplicationProperties["OrderType"] = orderType;
        message.ApplicationProperties.Add("user.CompanyID", "1");
        message.ApplicationProperties.Add("user.Source", "TestProject");
        message.ApplicationProperties.Add("user.Timestamp", DateTime.UtcNow.ToString("O"));

        await sender.SendMessageAsync(message);
        Console.WriteLine($"[OK] Message sent: {bodyToSend}");
        Console.WriteLine($"   MessageId: {message.MessageId}");
    }

    static async Task SendMessageToQueueAsync()
    {
        Console.Write("Enter message to send (or press Enter for default): ");
        var messageText = Console.ReadLine();
        if (string.IsNullOrEmpty(messageText))
        {
            messageText = $"Test message at {DateTime.Now}";
        }

        Console.WriteLine($"Sending message to Queue: {QueueName}...\n");

        await using var client = new ServiceBusClient(ServiceBusConnectionString);
        await using var sender = client.CreateSender(QueueName);

        var message = new ServiceBusMessage(messageText)
        {
            MessageId = Guid.NewGuid().ToString(),
            ContentType = "text/plain"
        };

        await sender.SendMessageAsync(message);
        Console.WriteLine($"[OK] Message sent: {messageText}");
        Console.WriteLine($"   MessageId: {message.MessageId}");
    }

    static async Task ReceiveMessagesFromSubscriptionAsync()
    {
        Console.WriteLine($"Receiving messages from Subscription: {SubscriptionName}...\n");
        Console.WriteLine("(Listening for 10 seconds...)\n");

        await using var client = new ServiceBusClient(ServiceBusConnectionString);

        var processorOptions = new ServiceBusProcessorOptions
        {
            MaxConcurrentCalls = 1,
            AutoCompleteMessages = false,
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        };

        await using var processor = client.CreateProcessor(TopicName, SubscriptionName, processorOptions);

        processor.ProcessMessageAsync += async args =>
        {
            var body = args.Message.Body.ToString();
            Console.WriteLine($"[RECEIVED] from Subscription:");
            Console.WriteLine($"   MessageId: {args.Message.MessageId}");
            Console.WriteLine($"   Subject: {args.Message.Subject}");
            Console.WriteLine($"   Body: {body}");
            Console.WriteLine($"   EnqueuedTime: {args.Message.EnqueuedTime}");

            if (args.Message.ApplicationProperties.Count > 0)
            {
                Console.WriteLine("   Properties:");
                foreach (var prop in args.Message.ApplicationProperties)
                {
                    Console.WriteLine($"      {prop.Key}: {prop.Value}");
                }
            }

            await args.CompleteMessageAsync(args.Message);
            Console.WriteLine($"   [OK] Message completed\n");
        };

        processor.ProcessErrorAsync += args =>
        {
            Console.WriteLine($"[ERROR]: {args.Exception.Message}");
            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync();
        await Task.Delay(TimeSpan.FromSeconds(10));
        await processor.StopProcessingAsync();

        Console.WriteLine("Stopped listening.");
    }

    static async Task ReceiveMessagesFromQueueAsync()
    {
        Console.WriteLine($"Receiving messages from Queue: {QueueName}...\n");
        Console.WriteLine("(Listening for 10 seconds...)\n");

        await using var client = new ServiceBusClient(ServiceBusConnectionString);
        await using var receiver = client.CreateReceiver(QueueName, new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock
        });

        var messages = await receiver.ReceiveMessagesAsync(maxMessages: 10, maxWaitTime: TimeSpan.FromSeconds(10));

        foreach (var message in messages)
        {
            Console.WriteLine($"[RECEIVED] from Queue:");
            Console.WriteLine($"   MessageId: {message.MessageId}");
            Console.WriteLine($"   Body: {message.Body}");
            Console.WriteLine($"   EnqueuedTime: {message.EnqueuedTime}");

            await receiver.CompleteMessageAsync(message);
            Console.WriteLine($"   [OK] Message completed\n");
        }

        Console.WriteLine($"Total messages received: {messages.Count}");
    }

    static async Task PeekMessagesAsync()
    {
        Console.WriteLine("Peeking messages (without removing)...\n");
        Console.Write("Enter entity name (topic/subscription or queue): ");
        var entityName = Console.ReadLine();
        Console.Write("Is this a queue? (y/n): ");
        var isQueue = Console.ReadLine()?.ToLower() == "y";

        await using var client = new ServiceBusClient(ServiceBusConnectionString);

        if (isQueue)
        {
            await using var receiver = client.CreateReceiver(entityName!);
            var messages = await receiver.PeekMessagesAsync(maxMessages: 10);
            PrintPeekedMessages(messages);
        }
        else
        {
            Console.Write("Enter subscription name: ");
            var subName = Console.ReadLine();
            await using var receiver = client.CreateReceiver(entityName!, subName!);
            var messages = await receiver.PeekMessagesAsync(maxMessages: 10);
            PrintPeekedMessages(messages);
        }
    }

    static void PrintPeekedMessages(IReadOnlyList<ServiceBusReceivedMessage> messages)
    {
        Console.WriteLine($"\nFound {messages.Count} messages:\n");
        foreach (var msg in messages)
        {
            Console.WriteLine($"[PEEK] Message: {msg.MessageId}");
            Console.WriteLine($"   Subject: {msg.Subject}");
            Console.WriteLine($"   Body: {msg.Body}");
            Console.WriteLine($"   Enqueued: {msg.EnqueuedTime}");
            Console.WriteLine();
        }
    }


    static async Task DeleteTestEntitiesAsync()
    {
        Console.WriteLine("Deleting test entities...\n");

        var adminClient = new ServiceBusAdministrationClient(ServiceBusConnectionString);

        if (await adminClient.TopicExistsAsync(TopicName))
        {
            await adminClient.DeleteTopicAsync(TopicName);
            Console.WriteLine($"[OK] Topic '{TopicName}' deleted.");
        }

        if (await adminClient.QueueExistsAsync(QueueName))
        {
            await adminClient.DeleteQueueAsync(QueueName);
            Console.WriteLine($"[OK] Queue '{QueueName}' deleted.");
        }
    }
}
