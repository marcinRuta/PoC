using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using System.Net.Http;
using System.Threading.Tasks;
using System.Text.Json;
using System.Collections.Generic;

namespace BrownBagPoc.Function;

public class fetchOpportunityFunction
{
    private readonly ILogger<fetchOpportunityFunction> _logger;
    private readonly HttpClient _httpClient;

    public fetchOpportunityFunction(ILogger<fetchOpportunityFunction> logger, HttpClient httpClient)
    {
        _logger = logger;
        _httpClient = httpClient;
    }

    [Function("fetchOpportunityFunction")]
    public async Task<IActionResult> Run(
        [HttpTrigger(AuthorizationLevel.Function, "get", "post")] HttpRequest req,
        string opportunityId)
    {
        _logger.LogInformation($"Fetching opportunity with ID: {opportunityId}");

        try
        {
            var opportunity = await FetchOpportunityFromSalesforce(opportunityId);
            return new OkObjectResult(opportunity);
        }
        catch (Exception ex)
        {
            _logger.LogError($"Error fetching opportunity: {ex.Message}");
            return new BadRequestObjectResult($"Error fetching opportunity: {ex.Message}");
        }
    }

    private async Task<object> FetchOpportunityFromSalesforce(string opportunityId)
    {
        // Get Salesforce credentials from environment
        var salesforceInstance = Environment.GetEnvironmentVariable("SALESFORCE_INSTANCE");
        var consumerKey = Environment.GetEnvironmentVariable("SALESFORCE_CONSUMER_KEY");
        var consumerSecret = Environment.GetEnvironmentVariable("SALESFORCE_CONSUMER_SECRET");

        if (string.IsNullOrEmpty(salesforceInstance) || string.IsNullOrEmpty(consumerKey) || 
            string.IsNullOrEmpty(consumerSecret))
        {
            throw new InvalidOperationException("Salesforce credentials not configured");
        }

        // Fetch OAuth token
        var accessToken = await GetSalesforceAccessToken(salesforceInstance, consumerKey, consumerSecret);

        var url = $"https://{salesforceInstance}/services/data/v60.0/sobjects/Opportunity/{opportunityId}";

        var request = new HttpRequestMessage(HttpMethod.Get, url);
        request.Headers.Add("Authorization", $"Bearer {accessToken}");
        request.Headers.Add("Accept", "application/json");

        var response = await _httpClient.SendAsync(request);
        response.EnsureSuccessStatusCode();

        var content = await response.Content.ReadAsStringAsync();
        _logger.LogInformation($"Salesforce API response: {content}");
        
        var opportunity = JsonSerializer.Deserialize<Dictionary<string, object>>(content);
        var transformedOpportunity = new
        {
            success = true,
            data = opportunity,
            fetchedAt = DateTime.UtcNow,
            message = $"Successfully fetched opportunity {opportunityId}"
        };
        
        var jsonOutput = JsonSerializer.Serialize(transformedOpportunity, new JsonSerializerOptions { WriteIndented = true });
        _logger.LogInformation($"Transformed output: {jsonOutput}");

        return transformedOpportunity;
    }

    private async Task<string> GetSalesforceAccessToken(string instance, string consumerKey, string consumerSecret)
    {
        var tokenUrl = $"https://{instance}/services/oauth2/token";

        var body = new FormUrlEncodedContent(new Dictionary<string, string>
        {
            { "grant_type", "client_credentials" },
            { "client_id", consumerKey },
            { "client_secret", consumerSecret }
        });

        try
        {
            var response = await _httpClient.PostAsync(tokenUrl, body);
            response.EnsureSuccessStatusCode();

            var content = await response.Content.ReadAsStringAsync();
            _logger.LogInformation($"OAuth token response: {content}");
            
            var jsonResponse = JsonSerializer.Deserialize<JsonElement>(content);
            var accessToken = jsonResponse.GetProperty("access_token").GetString();
            
            if (string.IsNullOrEmpty(accessToken))
            {
                throw new InvalidOperationException("Failed to obtain access token from Salesforce");
            }
            return accessToken;
        }
        catch (Exception ex)
        {
            _logger.LogError($"Error fetching Salesforce access token: {ex.Message}");
            try
            {
                var errorResponse = await _httpClient.PostAsync(tokenUrl, body);
                var errorContent = await errorResponse.Content.ReadAsStringAsync();
                _logger.LogError($"OAuth error response: {errorContent}");
            }
            catch
            {
                // Silently ignore if we can't get error details
            }
            throw;
        }
    }
}