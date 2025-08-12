using System;
using System.Collections.Generic;
using System.Text.Json;

namespace ValuationLambda
{
    public class SchemaValidator
    {
        // Define the expected fields and minimal types (string/int/number/array/bool) for ObjectLocationDetails
        private readonly Dictionary<string, string> _objectLocationDetailsSchema = new()
        {
            // key -> type
            {"GoogleAddress", "string"},
            {"GoogleLatitude", "number"},
            {"GoogleLongitude", "number"},
            {"GooglePincode", "string"},
            {"Locality", "string"},
            {"GeoCodedResponseGoogle", "string"},
            {"SocietyName", "string"},
            {"SocietyId", "number"},
            {"SocietySource", "number"},
            {"VillageId", "number"},
            {"SocietyAddress", "string"},
            {"SocietyLatitude", "number"},
            {"SocietyLongitude", "number"}
            // Id, CreateDate handled by lambda
        };

        // Minimal ObjectData schema (includes many fields from your list)
        private readonly Dictionary<string, string> _objectDataSchema = new()
        {
            {"ObjectReference", "string"},
            {"RegionId", "number"},
            {"UserAccessId", "number"},
            {"SessionKey", "string"},
            {"StepNo", "number"},
            {"QualityOfLocation", "number"},
            {"Category", "string"},
            {"Purpose", "string"},
            {"PurposeType", "number"},
            {"BuiltupAreaSqFt", "number"},
            {"CarpetAreaSqFt", "number"},
            {"FloorNb", "number"},
            {"RoomNb", "number"},
            {"BathRoomNb", "number"},
            {"NumberOfBalcony", "number"},
            {"CoveredParking", "number"},
            {"OpenParking", "number"},
            {"FurnishType", "number"},
            {"ApartmentFacing", "number"},
            {"AgeOfBuilding", "number"},
            {"LuxuryObject", "number"},
            {"BuildCondition", "number"},
            {"Lift", "number"},
            {"NumberOfFloor", "number"},
            {"AmenitiesId", "array"} // can be an array of ints
        };

        /// <summary>
        /// Validate object location details JSON element
        /// </summary>
        public (bool valid, List<string> errors) ValidateObjectLocationDetails(JsonElement el)
        {
            var errors = new List<string>();
            if (el.ValueKind != JsonValueKind.Object)
            {
                errors.Add("Payload must be a JSON object.");
                return (false, errors);
            }

            foreach (var kv in _objectLocationDetailsSchema)
            {
                if (el.TryGetProperty(kv.Key, out var prop))
                {
                    if (!IsType(prop, kv.Value))
                        errors.Add($"Property {kv.Key} must be of type {kv.Value}.");
                }
                else
                {
                    // Not all fields are mandatory; only validate if present.
                    // If you want required fields, add here.
                }
            }

            return (errors.Count == 0, errors);
        }

        /// <summary>
        /// Validate object data (stage 2 & 3)
        /// </summary>
        public (bool valid, List<string> errors) ValidateObjectData(JsonElement el)
        {
            var errors = new List<string>();
            if (el.ValueKind != JsonValueKind.Object)
            {
                errors.Add("Payload must be a JSON object.");
                return (false, errors);
            }

            foreach (var kv in _objectDataSchema)
            {
                if (el.TryGetProperty(kv.Key, out var prop))
                {
                    if (!IsType(prop, kv.Value))
                        errors.Add($"Property {kv.Key} must be of type {kv.Value}.");
                }
            }

            // Additional semantic checks (example): ensure required fields on stage 2/3
            if (!el.TryGetProperty("CarpetAreaSqFt", out _))
                errors.Add("CarpetAreaSqFt is expected (can be null but property should be present).");
            if (!el.TryGetProperty("FloorNb", out _))
                errors.Add("FloorNb is expected.");

            return (errors.Count == 0, errors);
        }

        private static bool IsType(JsonElement el, string type)
        {
            return type switch
            {
                "string" => el.ValueKind == JsonValueKind.String || el.ValueKind == JsonValueKind.Number || el.ValueKind == JsonValueKind.True || el.ValueKind == JsonValueKind.False, // allow coercion
                "number" => el.ValueKind == JsonValueKind.Number || (el.ValueKind == JsonValueKind.String && double.TryParse(el.GetString(), out _)),
                "array" => el.ValueKind == JsonValueKind.Array,
                "bool" => el.ValueKind == JsonValueKind.True || el.ValueKind == JsonValueKind.False,
                _ => true
            };
        }
    }
}