using Confluent.Kafka;
using System.Diagnostics.Metrics;

namespace KafkaLibrary.Options
{
    public record KafkaSubscribeSection
    {
        public required string BootstrapServers { get; init; }
        public required ICollection<string> Topics { get; init; }
        public required string GroupId { get; init; }
        public required AutoOffsetReset AutoOffsetReset { get; init; }
        public bool EnableAutoCommit { get; init; } = true;
        public int AutoCommitIntervalMs { get; init; } = 5000;
        public int CommitPeriod { get; init; } = 10;
        public int RetryTimeOut { get; init; } = 5000;
        public int RetryCount { get; init; } = 10;
        public string? DeadLetterTopic { get; set; } = null;
        public int KafkaFlushTimeoutSecond { get; init; } = 10;

    }
}
