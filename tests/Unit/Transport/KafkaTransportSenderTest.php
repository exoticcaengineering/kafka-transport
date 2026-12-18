<?php

declare(strict_types=1);

namespace Exoticca\KafkaMessenger\Tests\Unit\Transport;

use Exception;
use Exoticca\KafkaMessenger\SchemaRegistry\SchemaRegistryManager;
use Exoticca\KafkaMessenger\Transport\KafkaConnection;
use Exoticca\KafkaMessenger\Transport\KafkaTransportSender;
use Exoticca\KafkaMessenger\Transport\Serializer\MessageSerializer;
use Exoticca\KafkaMessenger\Transport\Stamp\KafkaForceFlushStamp;
use Exoticca\KafkaMessenger\Transport\Stamp\KafkaMessageKeyStamp;
use Exoticca\KafkaMessenger\Transport\Stamp\KafkaMessageStamp;
use Exoticca\KafkaMessenger\Transport\Stamp\KafkaMessageVersionStamp;
use Exoticca\KafkaMessenger\Transport\Stamp\KafkaNoFlushStamp;
use Exoticca\KafkaMessenger\Transport\Stamp\KafkaTombstoneStamp;
use PHPUnit\Framework\Attributes\AllowMockObjectsWithoutExpectations;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RdKafka\Message;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Exception\TransportException;
use Symfony\Component\Messenger\Stamp\StampInterface;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;

#[CoversClass(KafkaTransportSender::class)]
#[CoversClass(MessageSerializer::class)]
#[CoversClass(KafkaMessageStamp::class)]
#[CoversClass(KafkaMessageKeyStamp::class)]
#[AllowMockObjectsWithoutExpectations]
final class KafkaTransportSenderTest extends TestCase
{
    private KafkaConnection $connection;
    private SerializerInterface $serializer;
    private SchemaRegistryManager $schemaRegistryManager;
    private KafkaTransportSender $sender;

    protected function setUp(): void
    {
        $this->connection = $this->createMock(KafkaConnection::class);
        $this->serializer = $this->createMock(SerializerInterface::class);
        $this->schemaRegistryManager = $this->createMock(SchemaRegistryManager::class);
    }

    public function test_send_with_valid_envelope(): void
    {
        $envelope = new Envelope(new \stdClass());
        $encodedEnvelope = [
            'body' => 'encoded_body',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'message_type'
            ]
        ];

        $this->serializer->expects($this->once())
            ->method('encode')
            ->with($envelope)
            ->willReturn($encodedEnvelope);

        $this->connection->expects($this->once())
            ->method('produce')
            ->with(
                \RD_KAFKA_PARTITION_UA,
                \RD_KAFKA_CONF_OK,
                'encoded_body',
                null,
                $encodedEnvelope['headers'],
                true,
                'message_type',
                $this->isCallable()
            );

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $result = $this->sender->send($envelope);

        $this->assertSame($envelope, $result);
    }

    #[TestWith(['received-key'])]
    #[TestWith([''])]
    #[TestWith([null])]
    public function test_resending_a_received_message_keeps_its_key(?string $key): void
    {
        $message = new Message();
        $message->key = $key;

        $this->assertSame($key, $this->keyProducedFor(new KafkaMessageStamp($message)));
    }

    public function test_key_stamp_overrides_the_key_of_a_received_message(): void
    {
        $message = new Message();
        $message->key = 'received-key';

        $this->assertSame('new-key', $this->keyProducedFor(new KafkaMessageStamp($message), new KafkaMessageKeyStamp('new-key')));
    }

    private function keyProducedFor(StampInterface ...$stamps): ?string
    {
        $this->serializer->method('encode')->willReturn([
            'body' => 'encoded_body',
            'headers' => [MessageSerializer::identifierHeaderKey() => 'message_type'],
        ]);
        $producedKey = null;
        $this->connection->expects($this->once())
            ->method('produce')
            ->willReturnCallback(function ($partition, $messageFlags, $body, $key) use (&$producedKey): void {
                $producedKey = $key;
            });

        (new KafkaTransportSender($this->connection, null, $this->serializer))->send(new Envelope(new \stdClass(), $stamps));

        return $producedKey;
    }

    public function test_send_with_schema_registry_and_php_serializer_throws_exception(): void
    {
        $envelope = new Envelope(new \stdClass());
        $encodedEnvelope = [
            'body' => 'encoded_body',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'message_type'
            ]
        ];

        $this->serializer = new PhpSerializer();

        $this->sender = new KafkaTransportSender(
            $this->connection,
            null,
            $this->serializer,
            $this->schemaRegistryManager
        );

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('Schema registry is enabled but the defined serializer is not compatible with it.');

        $this->sender->send($envelope);
    }

    public function test_send_with_version_stamp_encodes_with_target_version(): void
    {
        $envelope = new Envelope(new \stdClass(), [new KafkaMessageVersionStamp(3)]);
        $encodedEnvelope = [
            'body' => '{"id":1}',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'message_type'
            ]
        ];

        $this->serializer->method('encode')->willReturn($encodedEnvelope);

        $this->schemaRegistryManager->expects($this->once())
            ->method('encode')
            ->with(['id' => 1], 'topic', 'message_type', 3)
            ->willReturn('avro_body');

        $this->connection->expects($this->once())
            ->method('produce')
            ->willReturnCallback(function (...$args): void {
                $this->assertSame('avro_body', $args[7]('topic'));
            });

        $this->sender = new KafkaTransportSender(
            $this->connection,
            null,
            $this->serializer,
            $this->schemaRegistryManager
        );

        $this->sender->send($envelope);
    }

    public function test_send_with_kafka_message_key_stamp(): void
    {
        $keyStamp = new KafkaMessageKeyStamp('custom_key');
        $envelope = new Envelope(new \stdClass(), [$keyStamp]);
        $encodedEnvelope = [
            'body' => 'encoded_body',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'message_type'
            ]
        ];

        $this->serializer->expects($this->once())
            ->method('encode')
            ->with($envelope)
            ->willReturn($encodedEnvelope);

        $this->connection->expects($this->once())
            ->method('produce')
            ->with(
                \RD_KAFKA_PARTITION_UA,
                \RD_KAFKA_CONF_OK,
                'encoded_body',
                'custom_key',
                $encodedEnvelope['headers'],
                true,
                'message_type',
                $this->isCallable()
            );

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $result = $this->sender->send($envelope);

        $this->assertSame($envelope, $result);
    }

    public function test_send_with_both_no_flush_and_force_flush_stamps(): void
    {
        $noFlushStamp = new KafkaNoFlushStamp();
        $forceFlushStamp = new KafkaForceFlushStamp();
        $envelope = new Envelope(new \stdClass(), [$noFlushStamp, $forceFlushStamp]);
        $encodedEnvelope = [
            'body' => 'encoded_body',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'message_type'
            ]
        ];

        $this->serializer->expects($this->once())
            ->method('encode')
            ->with($envelope)
            ->willReturn($encodedEnvelope);

        $this->connection->expects($this->once())
            ->method('produce')
            ->with(
                \RD_KAFKA_PARTITION_UA,
                \RD_KAFKA_CONF_OK,
                'encoded_body',
                null,
                $encodedEnvelope['headers'],
                true,
                'message_type',
                $this->isCallable()
            );

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $result = $this->sender->send($envelope);

        $this->assertSame($envelope, $result);
    }

    public function test_send_with_missing_identifier_throws_exception(): void
    {
        $envelope = new Envelope(new \stdClass());
        $encodedEnvelope = [
            'body' => 'encoded_body',
            'headers' => []  // Missing identifier
        ];

        $this->serializer->expects($this->once())
            ->method('encode')
            ->with($envelope)
            ->willReturn($encodedEnvelope);

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $this->expectException(Exception::class);
        $this->expectExceptionMessage('Discriminatory name not found in envelope');

        $this->sender->send($envelope);
    }

    public function test_send_with_connection_exception(): void
    {
        $envelope = new Envelope(new \stdClass());
        $encodedEnvelope = [
            'body' => 'encoded_body',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'message_type'
            ]
        ];

        $this->serializer->expects($this->once())
            ->method('encode')
            ->with($envelope)
            ->willReturn($encodedEnvelope);

        $this->connection->expects($this->once())
            ->method('produce')
            ->willThrowException(new Exception('Connection error'));

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('Connection error');

        $this->sender->send($envelope);
    }

    public function test_encode_with_schema_registry(): void
    {
        $body = '{"data":"test"}';
        $topic = 'test-topic';
        $typeName = 'message_type';
        $encodedBody = 'encoded_body';

        $this->schemaRegistryManager->expects($this->once())
            ->method('encode')
            ->with(['data' => 'test'], $topic, $typeName)
            ->willReturn($encodedBody);

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer, $this->schemaRegistryManager);

        $result = $this->sender->encodeWithSchemaRegistry($topic, $body, $typeName);

        $this->assertEquals($encodedBody, $result);
    }

    public function test_encode_with_schema_registry_returns_original_body_when_registry_is_null(): void
    {
        $body = '{"data":"test"}';
        $topic = 'test-topic';
        $typeName = 'message_type';

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $result = $this->sender->encodeWithSchemaRegistry($topic, $body, $typeName);

        $this->assertEquals($body, $result);
    }

    public function test_send_encodes_with_the_mapped_avro_record_name(): void
    {
        $envelope = new Envelope(new \stdClass());
        $encodedEnvelope = [
            'body' => '{"id":1}',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'exoticca.booking.created'
            ]
        ];

        $this->serializer->method('encode')->willReturn($encodedEnvelope);

        $this->schemaRegistryManager->expects($this->once())
            ->method('encode')
            ->with(['id' => 1], 'topic', 'booking_created', null)
            ->willReturn('avro_body');

        $this->connection->expects($this->once())
            ->method('produce')
            ->willReturnCallback(function (...$args): void {
                $this->assertSame('exoticca.booking.created', $args[6]);
                $this->assertSame('avro_body', $args[7]('topic'));
            });

        $this->sender = new KafkaTransportSender(
            $this->connection,
            null,
            $this->serializer,
            $this->schemaRegistryManager,
            ['exoticca.booking.created' => 'booking_created']
        );

        $this->sender->send($envelope);
    }

    public function test_send_encodes_with_the_identifier_when_it_has_no_avro_record_name(): void
    {
        $envelope = new Envelope(new \stdClass());
        $encodedEnvelope = [
            'body' => '{"id":1}',
            'headers' => [
                MessageSerializer::identifierHeaderKey() => 'booking_cancelled'
            ]
        ];

        $this->serializer->method('encode')->willReturn($encodedEnvelope);

        $this->schemaRegistryManager->expects($this->once())
            ->method('encode')
            ->with(['id' => 1], 'topic', 'booking_cancelled', null)
            ->willReturn('avro_body');

        $this->connection->expects($this->once())
            ->method('produce')
            ->willReturnCallback(function (...$args): void {
                $this->assertSame('avro_body', $args[7]('topic'));
            });

        $this->sender = new KafkaTransportSender(
            $this->connection,
            null,
            $this->serializer,
            $this->schemaRegistryManager,
            ['exoticca.booking.created' => 'booking_created']
        );

        $this->sender->send($envelope);
    }

    public function test_resending_a_received_message_targets_its_source_topic(): void
    {
        $message = new Message();
        $message->topic_name = 'source-topic';

        $this->serializer->method('encode')->willReturn([
            'body' => '{}',
            'headers' => [MessageSerializer::identifierHeaderKey() => 'message_type'],
        ]);
        $this->connection->expects($this->once())
            ->method('produce')
            ->willReturnCallback(function (
                int $partition,
                int $messageFlags,
                ?string $body,
                ?string $key,
                array $headers,
                bool $forceFlush,
                ?string $identifier,
                ?callable $beforeProduceConvertBody,
                ?string $sourceTopic,
            ): void {
                $this->assertSame('{}', $body);
                $this->assertSame('source-topic', $sourceTopic);
            });

        (new KafkaTransportSender($this->connection, null, $this->serializer))
            ->send(new Envelope(new \stdClass(), [new KafkaMessageStamp($message)]));
    }

    public function test_send_tombstone_produces_a_null_body_without_avro(): void
    {
        $envelope = new Envelope(new \stdClass(), [new KafkaMessageKeyStamp('123'), new KafkaTombstoneStamp()]);
        $headers = [MessageSerializer::identifierHeaderKey() => 'message_type'];

        $this->serializer->method('encode')->willReturn(['body' => '{"id":123}', 'headers' => $headers]);
        $this->schemaRegistryManager->expects($this->never())->method('encode');
        $this->connection->expects($this->once())
            ->method('produce')
            ->with(\RD_KAFKA_PARTITION_UA, \RD_KAFKA_CONF_OK, null, '123', $headers, true, 'message_type', null);

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer, $this->schemaRegistryManager);

        $this->sender->send($envelope);
    }

    public function test_send_tombstone_accepts_an_empty_key(): void
    {
        $this->serializer->method('encode')->willReturn([
            'body' => '{}',
            'headers' => [MessageSerializer::identifierHeaderKey() => 'message_type'],
        ]);
        $this->connection->expects($this->once())
            ->method('produce')
            ->with(\RD_KAFKA_PARTITION_UA, \RD_KAFKA_CONF_OK, null, '');

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $this->sender->send(new Envelope(new \stdClass(), [new KafkaMessageKeyStamp(''), new KafkaTombstoneStamp()]));
    }

    public function test_send_tombstone_without_key_throws_exception(): void
    {
        $envelope = new Envelope(new \stdClass(), [new KafkaTombstoneStamp()]);

        $this->serializer->method('encode')->willReturn([
            'body' => '{"id":123}',
            'headers' => [MessageSerializer::identifierHeaderKey() => 'message_type'],
        ]);
        $this->connection->expects($this->never())->method('produce');

        $this->sender = new KafkaTransportSender($this->connection, null, $this->serializer);

        $this->expectException(TransportException::class);
        $this->expectExceptionMessage('A tombstone needs a message key');

        $this->sender->send($envelope);
    }
}
