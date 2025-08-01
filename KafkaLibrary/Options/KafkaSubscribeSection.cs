using Confluent.Kafka;

namespace KafkaLibrary.Options
{
    public record KafkaSubscribeSection
    {
        public required string BootstrapServers { get; init; }
        public required string Topic { get; init; }
        public required string GroupId { get; init; }
        public required AutoOffsetReset AutoOffsetReset { get; init; }
        public bool EnableAutoCommit { get; init; } = true;
        public int AutoCommitIntervalMs { get; init; } = 5000;
        public int CommitPeriod { get; init; } = 10;

    }
}
