# SDK Connection Guides

Flux speaks the standard Temporal gRPC wire protocol. You install the **unmodified official Temporal SDK** for your language and point the client address at `127.0.0.1:7233` (or `grpc.tryflux.dev:443` with TLS and an API key on Flux Cloud).

Optional `Apache-2.0 OR MIT` add-on packages in [`sdk/`](../sdk) are only needed if you want typed workflow forking (`fork` / `prune`) helpers or pre-configured `64 MiB` gRPC transport limits.

---

## Python

Official SDK repository: [`temporalio/sdk-python`](https://github.com/temporalio/sdk-python)

```bash
pip install temporalio
```

```python
from temporalio.client import Client

client = await Client.connect("127.0.0.1:7233", namespace="default")

# Optional Flux add-on (`pip install ./sdk/python`) for 64 MiB payloads + fork_workflow():
# from flux_temporal import Client as FluxClient, fork_workflow
# client = await FluxClient.connect("127.0.0.1:7233", namespace="default")
```

---

## TypeScript

Official SDK repository: [`temporalio/sdk-typescript`](https://github.com/temporalio/sdk-typescript)

```bash
npm install @temporalio/client @temporalio/worker @temporalio/workflow @temporalio/activity
```

```typescript
import { Connection, Client } from '@temporalio/client';

const connection = await Connection.connect({ address: '127.0.0.1:7233' });
const client = new Client({ connection, namespace: 'default' });

// Optional Flux add-on (`./sdk/typescript`) for 64 MiB+ payloads + forkWorkflow():
// import { FluxClient, forkWorkflow } from '@flux-systems/temporal';
// const fluxClient = await FluxClient.connect({ address: '127.0.0.1:7233' });
```

---

## Go

Official SDK repository: [`temporalio/sdk-go`](https://github.com/temporalio/sdk-go)

```bash
go get go.temporal.io/sdk
```

```go
package main

import (
	"log"
	"go.temporal.io/sdk/client"
)

func main() {
	c, err := client.Dial(client.Options{
		HostPort:  "127.0.0.1:7233",
		Namespace: "default",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
}
```

See [`sdk/go`](../sdk/go) for optional Go `ForkWorkflow` and `PruneBranches` helpers.

---

## Java

Official SDK repository: [`temporalio/sdk-java`](https://github.com/temporalio/sdk-java)

Maven dependency (`pom.xml`):

```xml
<dependency>
  <groupId>io.temporal</groupId>
  <artifactId>temporal-sdk</artifactId>
  <version>1.42.0</version>
</dependency>
```

```java
WorkflowServiceStubs service = WorkflowServiceStubs.newServiceStubs(
    WorkflowServiceStubsOptions.newBuilder()
        .setTarget("127.0.0.1:7233")
        .build()
);
WorkflowClient client = WorkflowClient.newInstance(service);
```

Run the end-to-end Java compatibility suite in [`tests/sdk_compat/java`](../tests/sdk_compat/java):

```bash
./tests/sdk_compat/java/run.sh
```

---

## Ruby

Official SDK repository: [`temporalio/sdk-ruby`](https://github.com/temporalio/sdk-ruby)

```bash
gem install temporalio
```

```ruby
require 'temporalio/client'

client = Temporalio::Client.connect('127.0.0.1:7233', 'default')
```

Run the end-to-end Ruby compatibility suite in [`tests/sdk_compat/ruby`](../tests/sdk_compat/ruby):

```bash
./tests/sdk_compat/ruby/run.sh
```

---

## PHP

Official SDK repository: [`temporalio/sdk-php`](https://github.com/temporalio/sdk-php) (with Spiral RoadRunner)

```bash
composer require temporal/sdk
```

```php
use Temporal\Client\GRPC\ServiceClient;
use Temporal\Client\WorkflowClient;

$workflowClient = WorkflowClient::create(ServiceClient::create('127.0.0.1:7233'));
```

Run the end-to-end PHP + RoadRunner compatibility suite in [`tests/sdk_compat/php`](../tests/sdk_compat/php):

```bash
./tests/sdk_compat/php/run.sh
```
