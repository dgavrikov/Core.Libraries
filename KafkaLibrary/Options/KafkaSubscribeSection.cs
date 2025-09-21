using Confluent.Kafka;

namespace KafkaLibrary.Options
{
    public record KafkaSection
    {
        public required string BootstrapServers { get; init; }
        public ProducerSection? Producer { get; init; }
        public IDictionary<string, ConsumerSection>? Consumers { get; init; }

        public record ProducerSection
        {
            public required Acks Acks { get; init; } = Acks.All;
            public required int MessageSendMaxRetries { get; init; } = 10;
            public required IDictionary<string, string> Topics { get; init; }
        }

        public record ConsumerSection
        {
            public required IEnumerable<string> Topics { get; init; }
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
}
