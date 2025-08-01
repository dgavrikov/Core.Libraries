using Confluent.Kafka;
using System.Text;

namespace KafkaLibrary.Tools
{
    public class HeaderBuilder
    {
        private readonly Headers _headers = [];

        public HeaderBuilder AddString(string key, string value)
        {
            _headers.Add(key, Encoding.UTF8.GetBytes(value));
            return this;
        }

        public Headers Build() => _headers;

        public static HeaderBuilder Create() => new();
    }
}
