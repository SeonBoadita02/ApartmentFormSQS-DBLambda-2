using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Amazon.Lambda.Core;
using Amazon.Lambda.APIGatewayEvents;
using ValuationLambda.Helpers;
using System.Net;
using Amazon.SQS;
using Amazon.DynamoDBv2;
using Microsoft.Extensions.Logging;

// Assembly attribute to use the default JSON serializer
[assembly: LambdaSerializer(typeof(Amazon.Lambda.Serialization.SystemTextJson.DefaultLambdaJsonSerializer))]

namespace ValuationLambda
{
    public class Function
    {
        private static readonly AmazonDynamoDBClient DynamoDbClient = new();
        private static readonly AmazonSQSClient SqsClient = new();
        
        private readonly SchemaValidator _validator;
        private readonly string _locationTable = "DATA.ObjectLocationDetails";
        private readonly string _objectDataTable = "DATA.ObjectData";
        private readonly string? _validationSqsQueueUrl;

        public Function()
        {
            _validator = new SchemaValidator();
            _validationSqsQueueUrl = Environment.GetEnvironmentVariable("VALIDATION_SQS_URL");
            
            if (string.IsNullOrWhiteSpace(_validationSqsQueueUrl))
            {
                LambdaLogger.Log("WARNING: VALIDATION_SQS_URL environment variable not set");
            }
        }

        public async Task<APIGatewayProxyResponse> FunctionHandler(APIGatewayProxyRequest request, ILambdaContext context)
        {
            var ddbHelper = new DynamoDbHelper(DynamoDbClient, context.Logger);

            try
            {
                if (string.IsNullOrWhiteSpace(request?.Body))
                {
                    context.Logger.LogLine("Empty or null request body received");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Request body is required" });
                }

                JsonDocument doc;
                try
                {
                    doc = JsonDocument.Parse(request.Body);
                }
                catch (JsonException je)
                {
                    context.Logger.LogLine($"JSON parse error: {je.Message}");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Invalid JSON format", details = je.Message });
                }

                using (doc)
                {
                    var root = doc.RootElement;

                    if (!TryGetStageNumber(root, out int stageNo))
                    {
                        return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "StageNo is required and must be 1, 2, or 3" });
                    }

                    long? transactionId = null;
                    if (stageNo > 1)
                    {
                        if (!TryGetTransactionId(root, out long txId))
                        {
                            return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "TransactionId is required and must be a valid number for Stage 2 and 3" });
                        }
                        transactionId = txId;
                    }

                    string? action = ExtractActionParameter(request);

                    return stageNo switch
                    {
                        1 => await HandleStage1(root, context, ddbHelper),
                        2 => await HandleStage2(root, transactionId!.Value, context, ddbHelper),
                        3 => await HandleStage3(root, transactionId!.Value, action, context, ddbHelper),
                        _ => CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Invalid StageNo. Must be 1, 2, or 3." })
                    };
                }
            }
            catch (Exception ex)
            {
                context.Logger.LogLine($"Unhandled exception in FunctionHandler: {ex}");
                return CreateApiResponse(HttpStatusCode.InternalServerError, new { error = "An internal error occurred" });
            }
        }

        private static bool TryGetStageNumber(JsonElement root, out int stageNo)
        {
            stageNo = 0;
            return root.TryGetProperty("StageNo", out var stageElement) && 
                stageElement.TryGetInt32(out stageNo) && 
                stageNo is >= 1 and <= 3;
        }

        private static bool TryGetTransactionId(JsonElement root, out long transactionId)
        {
            transactionId = 0;

            if (!root.TryGetProperty("TransactionId", out var txElement))
                return false;

            switch (txElement.ValueKind)
            {
                case JsonValueKind.String:
                    var strVal = txElement.GetString();
                    if (!string.IsNullOrWhiteSpace(strVal) && long.TryParse(strVal, out long parsedLong))
                    {
                        transactionId = parsedLong;
                        return true;
                    }
                    break;

                case JsonValueKind.Number:
                    if (txElement.TryGetInt64(out long longVal))
                    {
                        transactionId = longVal;
                        return true;
                    }
                    break;
            }

            return false;
        }

        private static string? ExtractActionParameter(APIGatewayProxyRequest request)
        {
            if (request.QueryStringParameters?.TryGetValue("action", out string? action) == true)
            {
                return string.IsNullOrWhiteSpace(action) ? null : action.Trim();
            }
            return null;
        }

        private static APIGatewayProxyResponse CreateApiResponse(HttpStatusCode status, object body)
        {
            return new APIGatewayProxyResponse
            {
                StatusCode = (int)status,
                Body = JsonSerializer.Serialize(body, new JsonSerializerOptions 
                { 
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase 
                }),
                Headers = new Dictionary<string, string> 
                { 
                    { "Content-Type", "application/json" },
                    { "Access-Control-Allow-Origin", "*" },
                    { "Access-Control-Allow-Methods", "POST, OPTIONS" },
                    { "Access-Control-Allow-Headers", "Content-Type, Authorization" }
                }
            };
        }

        private async Task<APIGatewayProxyResponse> HandleStage1(JsonElement root, ILambdaContext context, DynamoDbHelper ddbHelper)
        {
            try
            {
                long transactionId = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                context.Logger.LogLine($"Processing Stage 1 with TransactionId: {transactionId}");

                var (isValid, errors) = _validator.ValidateObjectLocationDetails(root);
                if (!isValid)
                {
                    context.Logger.LogLine($"Stage 1 validation failed for TransactionId {transactionId}: {string.Join(", ", errors)}");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Validation failed", details = errors });
                }

                var item = JsonElementToDictionary(root);
                item["Id"] = transactionId; // Stored as long for DynamoDB Number type
                item["CreateDate"] = DateTime.UtcNow.ToString("O");
                item["Stage"] = 1;

                await ddbHelper.PutItemAsync(_locationTable, item);
                context.Logger.LogLine($"Item written to {_locationTable} for TransactionId: {transactionId}");

                context.Logger.LogLine($"Stage 1 completed successfully for TransactionId: {transactionId}");
                return CreateApiResponse(HttpStatusCode.OK, new { transactionId, message = "Stage 1 completed successfully" });
            }
            catch (Exception ex)
            {
                context.Logger.LogLine($"Error in HandleStage1 for TransactionId: {ex.Message}");
                return CreateApiResponse(HttpStatusCode.InternalServerError, new { error = "Failed to process Stage 1", details = ex.Message });
            }
        }

        private async Task<APIGatewayProxyResponse> HandleStage2(JsonElement root, long transactionId, ILambdaContext context, DynamoDbHelper ddbHelper)
        {
            try
            {
                context.Logger.LogLine($"Processing Stage 2 with TransactionId: {transactionId}");

                var stage1Data = await ddbHelper.GetItemAsync(_locationTable, transactionId.ToString());
                context.Logger.LogLine($"Stage 1 data retrieved for TransactionId {transactionId}: {JsonSerializer.Serialize(stage1Data)}");
                if (stage1Data == null || stage1Data.Count == 0)
                {
                    context.Logger.LogLine($"Stage 1 data not found for TransactionId: {transactionId}");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Stage 1 must be completed before Stage 2" });
                }

                var (isValid, errors) = _validator.ValidateObjectData(root);
                if (!isValid)
                {
                    context.Logger.LogLine($"Stage 2 validation failed for TransactionId {transactionId}: {string.Join(", ", errors)}");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Validation failed", details = errors });
                }

                var item = JsonElementToDictionary(root);
                item["Id"] = transactionId; // Stored as long for DynamoDB Number type
                item["CreateDate"] = DateTime.UtcNow.ToString("O");
                item["Stage"] = 2;

                await ddbHelper.PutItemAsync(_objectDataTable, item);
                context.Logger.LogLine($"Item written to {_objectDataTable} for TransactionId: {transactionId}");

                context.Logger.LogLine($"Stage 2 completed successfully for TransactionId: {transactionId}");
                return CreateApiResponse(HttpStatusCode.OK, new { transactionId, message = "Stage 2 completed successfully" });
            }
            catch (Exception ex)
            {
                context.Logger.LogLine($"Error in HandleStage2 for TransactionId {transactionId}: {ex.Message}");
                return CreateApiResponse(HttpStatusCode.InternalServerError, new { error = "Failed to process Stage 2", details = ex.Message });
            }
        }

        private async Task<APIGatewayProxyResponse> HandleStage3(JsonElement root, long transactionId, string? action, ILambdaContext context, DynamoDbHelper ddbHelper)
        {
            try
            {
                context.Logger.LogLine($"Processing Stage 3 with TransactionId: {transactionId}, Action: {action ?? "none"}");

                var stage2Data = await ddbHelper.GetItemAsync(_objectDataTable, transactionId.ToString());
                context.Logger.LogLine($"Stage 2 data retrieved for TransactionId {transactionId}: {JsonSerializer.Serialize(stage2Data)}");
                if (stage2Data == null || stage2Data.Count == 0)
                {
                    context.Logger.LogLine($"Stage 2 data not found for TransactionId: {transactionId}");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Stage 2 must be completed before Stage 3" });
                }

                var (isValid, errors) = _validator.ValidateObjectData(root);
                if (!isValid)
                {
                    context.Logger.LogLine($"Stage 3 validation failed for TransactionId {transactionId}: {string.Join(", ", errors)}");
                    return CreateApiResponse(HttpStatusCode.BadRequest, new { error = "Validation failed", details = errors });
                }

                var updatedFields = JsonElementToDictionary(root);
                updatedFields["Id"] = transactionId; // Stored as long for DynamoDB Number type
                updatedFields["UpdateDate"] = DateTime.UtcNow.ToString("O");
                updatedFields["Stage"] = 3;

                await ddbHelper.UpdateItemAsync(_objectDataTable, transactionId.ToString(), updatedFields);
                context.Logger.LogLine($"Item updated in {_objectDataTable} for TransactionId: {transactionId}");

                if (!string.IsNullOrWhiteSpace(action) && action.Equals("validate", StringComparison.OrdinalIgnoreCase))
                {
                    var validationResult = await ProcessValidation(transactionId, updatedFields, context, ddbHelper);
                    if (!validationResult.success)
                    {
                        return CreateApiResponse(HttpStatusCode.InternalServerError, new { error = validationResult.errorMessage });
                    }

                    context.Logger.LogLine($"Stage 3 completed with validation for TransactionId: {transactionId}");
                    return CreateApiResponse(HttpStatusCode.OK, new { transactionId, message = "Stage 3 completed and queued for validation" });
                }

                context.Logger.LogLine($"Stage 3 completed successfully for TransactionId: {transactionId}");
                return CreateApiResponse(HttpStatusCode.OK, new { transactionId, message = "Stage 3 completed successfully" });
            }
            catch (Exception ex)
            {
                context.Logger.LogLine($"Error in HandleStage3 for TransactionId {transactionId}: {ex.Message}");
                return CreateApiResponse(HttpStatusCode.InternalServerError, new { error = "Failed to process Stage 3", details = ex.Message });
            }
        }

        private async Task<(bool success, string? errorMessage)> ProcessValidation(long transactionId, Dictionary<string, object?> stage3Data, ILambdaContext context, DynamoDbHelper ddbHelper)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(_validationSqsQueueUrl))
                {
                    context.Logger.LogLine("Validation requested but SQS URL not configured");
                    return (false, "Validation service is not configured");
                }

                var stage1Data = await ddbHelper.GetItemAsync(_locationTable, transactionId.ToString());
                var stage2Data = await ddbHelper.GetItemAsync(_objectDataTable, transactionId.ToString());

                if (stage1Data == null || stage1Data.Count == 0)
                {
                    return (false, "Stage 1 data not found for validation");
                }

                if (stage2Data == null || stage2Data.Count == 0)
                {
                    return (false, "Stage 2 data not found for validation");
                }

                var payload = new
                {
                    transactionId,
                    stage1Data,
                    stage2Data,
                    stage3Data,
                    issuedAt = DateTime.UtcNow.ToString("O"),
                    requestId = context.AwsRequestId
                };

                var messageBody = JsonSerializer.Serialize(payload, new JsonSerializerOptions 
                { 
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase 
                });

                var sqsHelper = new SqsHelper(SqsClient, context.Logger, _validationSqsQueueUrl);
                await sqsHelper.SendMessageAsync(_validationSqsQueueUrl, messageBody);

                context.Logger.LogLine($"Validation message sent to SQS for TransactionId: {transactionId}");
                return (true, null);
            }
            catch (Exception ex)
            {
                context.Logger.LogLine($"Error in ProcessValidation for TransactionId {transactionId}: {ex.Message}");
                return (false, "Failed to queue validation request");
            }
        }

        private static Dictionary<string, object?> JsonElementToDictionary(JsonElement element)
        {
            var dictionary = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);

            if (element.ValueKind != JsonValueKind.Object)
                return dictionary;

            foreach (var property in element.EnumerateObject())
            {
                if (property.NameEquals("StageNo") || property.NameEquals("TransactionId"))
                    continue;

                var value = property.Value;
                dictionary[property.Name] = value.ValueKind switch
                {
                    JsonValueKind.String => value.GetString(),
                    JsonValueKind.True => true,
                    JsonValueKind.False => false,
                    JsonValueKind.Number => TryGetNumericValue(value),
                    JsonValueKind.Null => null,
                    JsonValueKind.Array => value.GetRawText(),
                    JsonValueKind.Object => value.GetRawText(),
                    _ => value.GetRawText()
                };
            }

            return dictionary;
        }

        private static object TryGetNumericValue(JsonElement value)
        {
            if (value.TryGetInt32(out int intValue))
                return intValue;
            if (value.TryGetInt64(out long longValue))
                return longValue;
            if (value.TryGetDouble(out double doubleValue))
                return doubleValue;
            if (value.TryGetDecimal(out decimal decimalValue))
                return decimalValue;
            
            return value.GetRawText();
        }
    }
}