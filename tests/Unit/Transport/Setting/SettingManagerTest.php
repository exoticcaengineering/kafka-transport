<?php

declare(strict_types=1);

namespace Exoticca\KafkaMessenger\Tests\Unit\Transport\Setting;

use Exoticca\KafkaMessenger\SchemaRegistry\Avro\AvroSubject;
use Exoticca\KafkaMessenger\Tests\Fixtures\TestMessage;
use Exoticca\KafkaMessenger\Tests\Fixtures\TestTombstone;
use Exoticca\KafkaMessenger\Transport\Setting\KafkaOptionList;
use Exoticca\KafkaMessenger\Transport\Setting\SettingManager;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

#[CoversClass(SettingManager::class)]
#[CoversClass(KafkaOptionList::class)]
#[CoversClass(AvroSubject::class)]
class SettingManagerTest extends TestCase
{
    private SettingManager $settingManager;

    protected function setUp(): void
    {
        $this->settingManager = new SettingManager();
    }

    public function test_returns_default_consumer_options_when_no_config_provided(): void
    {
        $result = $this->settingManager->setupConsumerOptions([], 'test context');

        $this->assertIsArray($result);
        $this->assertArrayHasKey('commit_async', $result);
        $this->assertArrayHasKey('consume_timeout_ms', $result);
        $this->assertArrayHasKey('validate_schema', $result);
        $this->assertArrayHasKey('topics', $result);
        $this->assertArrayHasKey('routing', $result);
        $this->assertArrayHasKey('config', $result);

        $this->assertTrue($result['commit_async']);
        $this->assertEquals(500, $result['consume_timeout_ms']);
        $this->assertFalse($result['validate_schema']);
    }

    public function test_returns_default_producer_options_when_no_config_provided(): void
    {
        $result = $this->settingManager->setupProducerOptions([], 'test context');

        $this->assertIsArray($result);
        $this->assertArrayHasKey('validate_schema', $result);
        $this->assertArrayHasKey('poll_timeout_ms', $result);
        $this->assertArrayHasKey('flush_timeout_ms', $result);
        $this->assertArrayHasKey('routing', $result);
        $this->assertArrayHasKey('topics', $result);
        $this->assertArrayHasKey('config', $result);

        $this->assertFalse($result['validate_schema']);
        $this->assertEquals(0, $result['poll_timeout_ms']);
        $this->assertEquals(10000, $result['flush_timeout_ms']);
    }

    public function test_merges_custom_consumer_options_with_defaults(): void
    {
        $config = [
            'consumer' => [
                'commit_async' => false,
                'consume_timeout_ms' => 1000,
                'config' => [
                    'group.id' => 'test-group'
                ]
            ]
        ];

        $result = $this->settingManager->setupConsumerOptions($config, 'test context');

        $this->assertFalse($result['commit_async']);
        $this->assertEquals(1000, $result['consume_timeout_ms']);
        $this->assertEquals('test-group', $result['config']['group.id']);
        $this->assertEquals('earliest', $result['config']['auto.offset.reset']);
    }

    public function test_merges_custom_producer_options_with_defaults(): void
    {
        $config = [
            'producer' => [
                'poll_timeout_ms' => 100,
                'flush_timeout_ms' => 5000,
                'config' => [
                    'client.id' => 'test-client' // Using a valid option from KafkaOptionList
                ]
            ]
        ];

        $result = $this->settingManager->setupProducerOptions($config, 'test context');

        $this->assertEquals(100, $result['poll_timeout_ms']);
        $this->assertEquals(5000, $result['flush_timeout_ms']);
        $this->assertEquals('test-client', $result['config']['client.id']);
    }

    public function test_throws_exception_for_invalid_consumer_option_key(): void
    {
        $config = [
            'consumer' => [
                'invalid_option' => 'value'
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid option(s) "invalid_option" test context');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_invalid_producer_option_key(): void
    {
        $config = [
            'producer' => [
                'invalid_option' => 'value'
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid option(s) "invalid_option" test context');

        $this->settingManager->setupProducerOptions($config, 'test context');
    }

    public function test_throws_exception_for_invalid_consumer_option_types(): void
    {
        $config = [
            'consumer' => [
                'commit_async' => 'not-a-boolean',
                'config' => [
                    'group.id' => 'test-group'
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('The "commit_async" option type must be boolean');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_commit_on_receive_with_static_membership(): void
    {
        $config = [
            'consumer' => [
                'commit_on_receive' => true,
                'config' => [
                    'group.id' => 'test-group',
                    'group.instance.id' => 'worker-1',
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('The "commit_on_receive" option can\'t be used with "group.instance.id"');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_invalid_producer_option_types(): void
    {
        $config = [
            'producer' => [
                'poll_timeout_ms' => 'not-an-integer'
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('The "poll_timeout_ms" option type must be integer');

        $this->settingManager->setupProducerOptions($config, 'test context');
    }

    public function test_accepts_valid_avro_records(): void
    {
        $config = [
            'producer' => [
                'avro_records' => ['exoticca.booking.created' => 'booking_created'],
            ]
        ];

        $result = $this->settingManager->setupProducerOptions($config, 'test context');

        $this->assertSame(['exoticca.booking.created' => 'booking_created'], $result['avro_records']);
    }

    /**
     * @return iterable<string, array{mixed, string}>
     */
    public static function invalidAvroRecords(): iterable
    {
        yield 'not a map' => [
            'booking_created',
            'The "avro_records" option type must be array, "string" test context.',
        ];
        yield 'list' => [
            ['booking_created'],
            'The "avro_records" option must map message identifiers to record names, a list given test context.',
        ];
        yield 'namespaced name' => [
            ['exoticca.booking.created' => 'com.exoticca.booking_created'],
            'The "avro_records" option maps "exoticca.booking.created" to "com.exoticca.booking_created", which is not a valid Avro record name without namespace test context.',
        ];
        yield 'not a string' => [
            ['exoticca.booking.created' => 1],
            'The "avro_records" option must map "exoticca.booking.created" to a string, "integer" given test context.',
        ];
        yield 'invalid character' => [
            ['exoticca.booking.created' => 'booking-created'],
            'The "avro_records" option maps "exoticca.booking.created" to "booking-created", which is not a valid Avro record name without namespace test context.',
        ];
        yield 'trailing newline' => [
            ['exoticca.booking.created' => "booking_created\n"],
            "The \"avro_records\" option maps \"exoticca.booking.created\" to \"booking_created\n\", which is not a valid Avro record name without namespace test context.",
        ];
    }

    #[DataProvider('invalidAvroRecords')]
    public function test_throws_exception_for_invalid_avro_records(mixed $avroRecords, string $expectedMessage): void
    {
        $config = [
            'producer' => [
                'avro_records' => $avroRecords,
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage($expectedMessage);

        $this->settingManager->setupProducerOptions($config, 'test context');
    }

    public function test_throws_exception_when_consumer_missing_required_config(): void
    {
        $config = [
            'consumer' => [
                'config' => [] // Missing group.id
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('The config(s) "group.id" are required');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_invalid_kafka_option(): void
    {
        $config = [
            'consumer' => [
                'config' => [
                    'group.id' => 'test-group',
                    'invalid.kafka.option' => 'value'
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Invalid config option "invalid.kafka.option"');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_non_string_kafka_value(): void
    {
        $config = [
            'consumer' => [
                'config' => [
                    'group.id' => 123 // Not a string
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Kafka config value "group.id" must be a string');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_invalid_consumer_routing(): void
    {
        $config = [
            'consumer' => [
                'routing' => [
                    [
                        'name' => 'route1',
                        // Missing 'class'
                    ]
                ],
                'config' => [
                    'group.id' => 'test-group'
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Each "routing" entry must contain "name" and "class"');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_non_existing_class_in_routing(): void
    {
        $config = [
            'consumer' => [
                'routing' => [
                    [
                        'name' => 'route1',
                        'class' => 'NonExistingClass'
                    ]
                ],
                'config' => [
                    'group.id' => 'test-group'
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('The class "NonExistingClass" specified in "routing" does not exist');

        $this->settingManager->setupConsumerOptions($config, 'test context');
    }

    public function test_throws_exception_for_invalid_producer_routing(): void
    {
        $config = [
            'producer' => [
                'routing' => [
                    [
                        'name' => 'route1',
                        // Missing 'topic'
                    ]
                ]
            ]
        ];

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Each "routing" entry must contain "name" and "topic"');

        $this->settingManager->setupProducerOptions($config, 'test context');
    }

    public function test_handles_valid_consumer_routing_correctly(): void
    {
        eval('namespace Exoticca\TestNamespace; class TestClass {}');

        $config = [
            'consumer' => [
                'routing' => [
                    [
                        'name' => 'route1',
                        'class' => 'Exoticca\TestNamespace\TestClass'
                    ]
                ],
                'config' => [
                    'group.id' => 'test-group'
                ]
            ]
        ];

        $result = $this->settingManager->setupConsumerOptions($config, 'test context');

        $this->assertIsArray($result['routing']);
        $this->assertCount(1, $result['routing']);
        $this->assertEquals('route1', $result['routing'][0]['name']);
        $this->assertEquals('Exoticca\TestNamespace\TestClass', $result['routing'][0]['class']);
    }

    public function test_handles_valid_producer_routing_correctly(): void
    {
        $config = [
            'producer' => [
                'routing' => [
                    [
                        'name' => 'route1',
                        'topic' => 'test-topic'
                    ]
                ]
            ]
        ];

        $result = $this->settingManager->setupProducerOptions($config, 'test context');

        $this->assertIsArray($result['routing']);
        $this->assertCount(1, $result['routing']);
        $this->assertEquals('route1', $result['routing'][0]['name']);
        $this->assertEquals('test-topic', $result['routing'][0]['topic']);
    }

    public function test_validates_consumer_kafka_options_correctly(): void
    {
        $config = [
            'consumer' => [
                'config' => [
                    'group.id' => 'test-group',
                    'auto.offset.reset' => 'latest',
                    'security.protocol' => 'ssl',
                ]
            ]
        ];

        $result = $this->settingManager->setupConsumerOptions($config, 'test context');

        $this->assertEquals('test-group', $result['config']['group.id']);
        $this->assertEquals('latest', $result['config']['auto.offset.reset']);
        $this->assertEquals('ssl', $result['config']['security.protocol']);
    }

    public function test_validates_producer_kafka_options_correctly(): void
    {
        $config = [
            'producer' => [
                'config' => [
                    'acks' => 'all',
                    'client.id' => 'test-producer',
                ]
            ]
        ];

        $result = $this->settingManager->setupProducerOptions($config, 'test context');

        $this->assertEquals('all', $result['config']['acks']);
        $this->assertEquals('test-producer', $result['config']['client.id']);
    }

    #[DataProvider('invalidTombstones')]
    public function test_throws_exception_for_invalid_tombstone(mixed $tombstone): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('The "tombstone" option must be a class with a static "fromKey" method');

        $this->settingManager->setupConsumerOptions([
            'consumer' => ['tombstone' => $tombstone, 'config' => ['group.id' => 'test-group']],
        ], 'test context');
    }

    public static function invalidTombstones(): iterable
    {
        yield 'not a string' => [true];
        yield 'missing class' => ['App\Missing'];
        yield 'class without fromKey' => [TestMessage::class];
        yield 'fromKey with more required arguments' => [(new class () {
            public static function fromKey(string $key, string $other): void
            {
            }
        })::class];
        yield 'fromKey without a string key' => [(new class () {
            public static function fromKey(int $key): void
            {
            }
        })::class];
        yield 'non-static fromKey' => [(new class () {
            public function fromKey(string $key): void
            {
            }
        })::class];
    }

    #[DataProvider('validTombstones')]
    public function test_accepts_a_valid_tombstone(string $tombstone): void
    {
        $result = $this->settingManager->setupConsumerOptions([
            'consumer' => ['tombstone' => $tombstone, 'config' => ['group.id' => 'test-group']],
        ], 'test context');

        $this->assertSame($tombstone, $result['tombstone']);
    }

    public static function validTombstones(): iterable
    {
        yield 'string key' => [TestTombstone::class];
        yield 'untyped key' => [(new class () {
            public static function fromKey($key): void
            {
            }
        })::class];
        yield 'union with string' => [(new class () {
            public static function fromKey(int|string $key): void
            {
            }
        })::class];
    }
}
