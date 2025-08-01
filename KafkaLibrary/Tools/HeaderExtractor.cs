using Confluent.Kafka;
using System.Text;

namespace KafkaLibrary.Tools
{
    public class HeaderExtractor(Headers headers)
    {
        private readonly Headers _headers = headers;

        public bool TryGetString(string key, out string? value)
        {
            if (_headers.Count == 0)
            {
                value = null;
                return false;
            }

            var result = _headers.FirstOrDefault(x => x.Key == key, null);
            if (result == null)
            {
                value = null;
                return false;
            }

            value = Encoding.UTF8.GetString(result.GetValueBytes());
            return true;
        }

        public static HeaderExtractor Create(Headers headers) => new(headers);
    }
}
