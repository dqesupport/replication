<?php
namespace Octava\Component\Replication\Exception;

use Doctrine\DBAL\Exception as DBALException;

class DBALWalkerException extends \RuntimeException implements DBALException
{

}
