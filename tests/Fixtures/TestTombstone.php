<?php

declare(strict_types=1);

namespace Exoticca\KafkaMessenger\Tests\Fixtures;

final class TestTombstone
{
    public function __construct(public readonly string $key)
    {
    }

    public static function eventName(): string
    {
        return 'test.tombstone';
    }

    public static function fromKey(string $key): self
    {
        return new self($key);
    }
}
