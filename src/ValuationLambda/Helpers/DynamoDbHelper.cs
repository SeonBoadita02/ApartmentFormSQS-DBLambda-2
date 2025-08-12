using System;
using System.Collections.Generic;
using System.Net;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Lambda.Core;

namespace ValuationLambda.Helpers
{
    public class DynamoDbHelper
    {
        private readonly IAmazonDynamoDB _dynamoDb;
        private readonly ILambdaLogger _logger;

        public DynamoDbHelper(IAmazonDynamoDB dynamoDb, ILambdaLogger logger)
        {
            _dynamoDb = dynamoDb;
            _logger = logger;
        }

        /// <summary>
        /// Insert/Update an item in the specified DynamoDB table
        /// </summary>
        public async Task<bool> PutItemAsync(string tableName, Dictionary<string, object?> item)
        {
            try
            {
                var dynamoItem = ConvertToDynamoAttributes(item);
                
                var request = new PutItemRequest
                {
                    TableName = tableName,
                    Item = dynamoItem
                };

                var response = await _dynamoDb.PutItemAsync(request);

                if (response.HttpStatusCode == HttpStatusCode.OK)
                {
                    var id = item.ContainsKey("Id") ? item["Id"]?.ToString() : "unknown";
                    _logger.LogLine($"Successfully inserted/updated item with Id: {id} in table: {tableName}");
                    return true;
                }

                _logger.LogLine($"Failed to insert/update item in table: {tableName}. Status: {response.HttpStatusCode}");
                return false;
            }
            catch (Exception ex)
            {
                _logger.LogLine($"Error inserting/updating DynamoDB item in table {tableName}: {ex}");
                return false;
            }
        }

        /// <summary>
        /// Retrieve an item from the specified DynamoDB table by Id
        /// </summary>
        public async Task<Dictionary<string, object?>?> GetItemAsync(string tableName, string id)
        {
            try
            {
                var request = new GetItemRequest
                {
                    TableName = tableName,
                    Key = new Dictionary<string, AttributeValue>
                    {
                        { "Id", new AttributeValue { N = id } } // Use Number type for Id
                    }
                };

                var response = await _dynamoDb.GetItemAsync(request);

                if (response.Item != null && response.Item.Count > 0)
                {
                    _logger.LogLine($"Fetched item with Id: {id} from table: {tableName}");
                    return ConvertFromDynamoAttributes(response.Item);
                }

                _logger.LogLine($"Item with Id {id} not found in table: {tableName}");
                return null;
            }
            catch (Exception ex)
            {
                _logger.LogLine($"Error fetching DynamoDB item with Id {id} from table {tableName}: {ex}");
                return null;
            }
        }

        /// <summary>
        /// Update specific fields of an existing item in DynamoDB
        /// </summary>
        public async Task<bool> UpdateItemAsync(string tableName, string id, Dictionary<string, object?> updatedFields)
        {
            try
            {
                var updateExpression = "SET ";
                var expressionAttributeValues = new Dictionary<string, AttributeValue>();
                var expressionAttributeNames = new Dictionary<string, string>();
                
                var fieldCount = 0;
                foreach (var field in updatedFields)
                {
                    // Skip the Id field as it's the key
                    if (string.Equals(field.Key, "Id", StringComparison.OrdinalIgnoreCase))
                        continue;

                    var attributeName = $"#{field.Key}";
                    var attributeValue = $":{field.Key.ToLower()}";

                    expressionAttributeNames[attributeName] = field.Key;
                    expressionAttributeValues[attributeValue] = ConvertToAttributeValue(field.Value);

                    if (fieldCount > 0)
                        updateExpression += ", ";
                    
                    updateExpression += $"{attributeName} = {attributeValue}";
                    fieldCount++;
                }

                if (fieldCount == 0)
                {
                    _logger.LogLine($"No fields to update for item with Id: {id} in table: {tableName}");
                    return true; // Nothing to update, but not an error
                }

                var request = new UpdateItemRequest
                {
                    TableName = tableName,
                    Key = new Dictionary<string, AttributeValue>
                    {
                        { "Id", new AttributeValue { N = id } } // Use Number type for Id
                    },
                    UpdateExpression = updateExpression,
                    ExpressionAttributeValues = expressionAttributeValues,
                    ExpressionAttributeNames = expressionAttributeNames,
                    ReturnValues = ReturnValue.UPDATED_NEW
                };

                var response = await _dynamoDb.UpdateItemAsync(request);

                if (response.HttpStatusCode == HttpStatusCode.OK)
                {
                    _logger.LogLine($"Successfully updated item with Id: {id} in table: {tableName}");
                    return true;
                }

                _logger.LogLine($"Failed to update item with Id: {id} in table: {tableName}. Status: {response.HttpStatusCode}");
                return false;
            }
            catch (Exception ex)
            {
                _logger.LogLine($"Error updating DynamoDB item with Id {id} in table {tableName}: {ex}");
                return false;
            }
        }

        /// <summary>
        /// Convert a Dictionary to DynamoDB AttributeValue format
        /// </summary>
        private static Dictionary<string, AttributeValue> ConvertToDynamoAttributes(Dictionary<string, object?> item)
        {
            var dynamoItem = new Dictionary<string, AttributeValue>();

            foreach (var kvp in item)
            {
                dynamoItem[kvp.Key] = ConvertToAttributeValue(kvp.Value);
            }

            return dynamoItem;
        }

        /// <summary>
        /// Convert a single object to DynamoDB AttributeValue
        /// </summary>
        private static AttributeValue ConvertToAttributeValue(object? value)
        {
            if (value == null)
                return new AttributeValue { NULL = true };

            return value switch
            {
                string s => new AttributeValue { S = s },
                int i => new AttributeValue { N = i.ToString() },
                long l => new AttributeValue { N = l.ToString() },
                double d => new AttributeValue { N = d.ToString() },
                decimal dec => new AttributeValue { N = dec.ToString() },
                float f => new AttributeValue { N = f.ToString() },
                bool b => new AttributeValue { BOOL = b },
                _ => new AttributeValue { S = value.ToString() }
            };
        }

        /// <summary>
        /// Convert DynamoDB AttributeValue format back to Dictionary
        /// </summary>
        private static Dictionary<string, object?> ConvertFromDynamoAttributes(Dictionary<string, AttributeValue> dynamoItem)
        {
            var item = new Dictionary<string, object?>();

            foreach (var kvp in dynamoItem)
            {
                var attr = kvp.Value;
                object? value = null;

                if (attr.S != null)
                    value = attr.S;
                else if (attr.N != null)
                {
                    // Try to parse as different numeric types
                    if (int.TryParse(attr.N, out int intVal))
                        value = intVal;
                    else if (long.TryParse(attr.N, out long longVal))
                        value = longVal;
                    else if (double.TryParse(attr.N, out double doubleVal))
                        value = doubleVal;
                    else
                        value = attr.N; // Keep as string if parsing fails
                }
                else if (attr.BOOL.HasValue)
                    value = attr.BOOL.Value;
                else if (attr.NULL == true)
                    value = null;
                else if (attr.SS?.Count > 0)
                    value = attr.SS;
                else if (attr.NS?.Count > 0)
                    value = attr.NS;
                else if (attr.BS?.Count > 0)
                    value = attr.BS;

                item[kvp.Key] = value;
            }

            return item;
        }
    }
}