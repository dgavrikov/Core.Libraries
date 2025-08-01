using Confluent.Kafka;

namespace KafkaLibrary.Services
{
    public interface IGatewayMessageHandler<K, M>
    {
        Task Handle(Message<K, M> message, CancellationToken cancellationToken);
    }
}
