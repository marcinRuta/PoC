using System;
using System.IO;
using Azure.Storage.Queues.Models;
using Azure.Storage.Blobs;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using System.Threading.Tasks;
using System.Text.Json;

namespace BrownBagPoc.Function;

public class processOpportunityEventFunction
{
    private readonly ILogger<processOpportunityEventFunction> _logger;

    public processOpportunityEventFunction(ILogger<processOpportunityEventFunction> logger)
    {
        _logger = logger;
    }

    [Function(nameof(processOpportunityEventFunction))]
    public async Task Run(
        [QueueTrigger("opportunity-brownbag-poc-queue", Connection = "storagebrownbagpoc_STORAGE")] QueueMessage message)
    {
        _logger.LogInformation($"========== Starting processOpportunityEventFunction ==========");
        _logger.LogInformation($"Processing message: {message.MessageText}");
        _logger.LogInformation($"Message ID: {message.MessageId}");
        _logger.LogInformation($"Dequeue Count: {message.DequeueCount}");

        try
        {
            var messageId = Guid.NewGuid().ToString();
            _logger.LogInformation($"Generated unique message ID: {messageId}");
            
            // Create a structured entry for blob storage
            var blobEntry = new
            {
                id = messageId,
                processedAt = DateTime.UtcNow,
                messageText = message.MessageText,
                messageId = message.MessageId,
                dequeueCount = message.DequeueCount,
                expiresOn = message.ExpiresOn,
                insertedOn = message.InsertedOn,
                nextVisibleOn = message.NextVisibleOn
            };

            // Serialize to JSON
            var jsonContent = JsonSerializer.Serialize(blobEntry, new JsonSerializerOptions { WriteIndented = true });
            _logger.LogInformation($"Serialized blob entry to JSON, length: {jsonContent.Length} characters");
            _logger.LogInformation($"Blob entry content: {jsonContent}");

            // Get blob storage connection string
            var connectionString = Environment.GetEnvironmentVariable("storagebrownbagpoc_STORAGE");
            if (string.IsNullOrEmpty(connectionString))
            {
                _logger.LogError("Blob storage connection string is not configured");
                throw new InvalidOperationException("Blob storage connection string not configured");
            }
            _logger.LogInformation("Connection string retrieved successfully");

            // Upload to blob storage using connection string
            _logger.LogInformation("Creating blob container client for 'poc-brown-bag-container'");
            var blobContainerClient = new BlobContainerClient(connectionString, "poc-brown-bag-container");
            
            var blobName = $"{DateTime.UtcNow:yyyy-MM-dd}/{DateTime.UtcNow:HH-mm-ss-fff}-{messageId}.json";
            _logger.LogInformation($"Generated blob name: {blobName}");
            
            var blobClient = blobContainerClient.GetBlobClient(blobName);
            _logger.LogInformation($"Blob client created for URI: {blobClient.Uri}");

            _logger.LogInformation("Starting blob upload...");
            await blobClient.UploadAsync(BinaryData.FromString(jsonContent), overwrite: true);
            
            _logger.LogInformation($"✓ Successfully saved message {messageId} to blob storage");
            _logger.LogInformation($"✓ Blob location: {blobName}");
            _logger.LogInformation($"========== processOpportunityEventFunction completed successfully ==========");
        }
        catch (Exception ex)
        {
            _logger.LogError($"✗ Error processing message: {ex.Message}");
            _logger.LogError($"✗ Exception type: {ex.GetType().Name}");
            _logger.LogError($"✗ Stack trace: {ex.StackTrace}");
            _logger.LogError($"========== processOpportunityEventFunction failed ==========");
            throw;
        }
    }
}