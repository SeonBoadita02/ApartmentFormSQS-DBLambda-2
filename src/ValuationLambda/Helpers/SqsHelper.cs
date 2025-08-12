using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Amazon.SQS;
using Amazon.SQS.Model;
using Amazon.Lambda.Core;

namespace ValuationLambda.Helpers
{
    public class SqsHelper
    {
        private readonly IAmazonSQS _sqs;
        private readonly ILambdaLogger _logger;
        private readonly string _defaultQueueUrl;

        public SqsHelper(IAmazonSQS sqs, ILambdaLogger logger, string defaultQueueUrl)
        {
            _sqs = sqs;
            _logger = logger;
            _defaultQueueUrl = defaultQueueUrl;
        }

        /// <summary>
        /// Send a message to the default SQS queue
        /// </summary>
        public async Task<bool> SendMessageAsync<T>(T messageBody)
        {
            return await SendMessageAsync(_defaultQueueUrl, messageBody);
        }

        /// <summary>
        /// Send a message to a specific SQS queue
        /// </summary>
        public async Task<bool> SendMessageAsync<T>(string queueUrl, T messageBody)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(queueUrl))
                {
                    _logger.LogLine("Queue URL is null or empty");
                    return false;
                }

                string messageJson;
                
                // Handle cases where messageBody is already a string (like JSON)
                if (messageBody is string stringMessage)
                {
                    messageJson = stringMessage;
                }
                else
                {
                    messageJson = JsonSerializer.Serialize(messageBody, new JsonSerializerOptions
                    {
                        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                    });
                }

                var request = new SendMessageRequest
                {
                    QueueUrl = queueUrl,
                    MessageBody = messageJson
                };

                var response = await _sqs.SendMessageAsync(request);

                if (!string.IsNullOrEmpty(response.MessageId))
                {
                    _logger.LogLine($"Message sent to SQS queue {queueUrl}. MessageId: {response.MessageId}");
                    return true;
                }

                _logger.LogLine($"Failed to send message to SQS queue: {queueUrl}");
                return false;
            }
            catch (Exception ex)
            {
                _logger.LogLine($"Error sending SQS message to queue {queueUrl}: {ex}");
                return false;
            }
        }

        /// <summary>
        /// Send a message with additional SQS attributes
        /// </summary>
        public async Task<bool> SendMessageWithAttributesAsync<T>(string queueUrl, T messageBody, 
            Dictionary<string, MessageAttributeValue> messageAttributes)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(queueUrl))
                {
                    _logger.LogLine("Queue URL is null or empty");
                    return false;
                }

                string messageJson;
                
                if (messageBody is string stringMessage)
                {
                    messageJson = stringMessage;
                }
                else
                {
                    messageJson = JsonSerializer.Serialize(messageBody, new JsonSerializerOptions
                    {
                        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                    });
                }

                var request = new SendMessageRequest
                {
                    QueueUrl = queueUrl,
                    MessageBody = messageJson,
                    MessageAttributes = messageAttributes
                };

                var response = await _sqs.SendMessageAsync(request);

                if (!string.IsNullOrEmpty(response.MessageId))
                {
                    _logger.LogLine($"Message with attributes sent to SQS queue {queueUrl}. MessageId: {response.MessageId}");
                    return true;
                }

                _logger.LogLine($"Failed to send message with attributes to SQS queue: {queueUrl}");
                return false;
            }
            catch (Exception ex)
            {
                _logger.LogLine($"Error sending SQS message with attributes to queue {queueUrl}: {ex}");
                return false;
            }
        }

        /// <summary>
        /// Send a message with delay (for delayed processing)
        /// </summary>
        public async Task<bool> SendDelayedMessageAsync<T>(string queueUrl, T messageBody, int delaySeconds)
        {
            try
            {
                if (string.IsNullOrWhiteSpace(queueUrl))
                {
                    _logger.LogLine("Queue URL is null or empty");
                    return false;
                }

                // SQS supports delay up to 15 minutes (900 seconds)
                if (delaySeconds < 0 || delaySeconds > 900)
                {
                    _logger.LogLine($"Delay seconds must be between 0 and 900. Provided: {delaySeconds}");
                    return false;
                }

                string messageJson;
                
                if (messageBody is string stringMessage)
                {
                    messageJson = stringMessage;
                }
                else
                {
                    messageJson = JsonSerializer.Serialize(messageBody, new JsonSerializerOptions
                    {
                        PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                    });
                }

                var request = new SendMessageRequest
                {
                    QueueUrl = queueUrl,
                    MessageBody = messageJson,
                    DelaySeconds = delaySeconds
                };

                var response = await _sqs.SendMessageAsync(request);

                if (!string.IsNullOrEmpty(response.MessageId))
                {
                    _logger.LogLine($"Delayed message sent to SQS queue {queueUrl} with {delaySeconds}s delay. MessageId: {response.MessageId}");
                    return true;
                }

                _logger.LogLine($"Failed to send delayed message to SQS queue: {queueUrl}");
                return false;
            }
            catch (Exception ex)
            {
                _logger.LogLine($"Error sending delayed SQS message to queue {queueUrl}: {ex}");
                return false;
            }
        }
    }
}