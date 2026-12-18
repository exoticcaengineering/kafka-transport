<?php

declare(strict_types=1);

namespace Exoticca\KafkaMessenger\Transport\Stamp;

use Symfony\Component\Messenger\Stamp\NonSendableStampInterface;

/**
 * Sends the message as a tombstone: its key with a null value. Needs a KafkaMessageKeyStamp.
 */
final class KafkaTombstoneStamp implements NonSendableStampInterface
{
}
