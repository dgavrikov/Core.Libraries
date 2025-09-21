using Confluent.Kafka;

namespace KafkaLibrary.Services
{
    public interface IGatewayMessageHandler<K, M>
    {
        Task HandleAsync(Message<K, M> message, CancellationToken cancellationToken);
    }
}
