# apiserver-network-proxy

Created due to https://github.com/kubernetes/org/issues/715.

See [the KEP proposal for architecture and details](https://github.com/kubernetes/enhancements/tree/master/keps/sig-api-machinery/1281-network-proxy#proposal).

## Community, discussion, contribution, and support

Learn how to engage with the Kubernetes community on the [community page](http://kubernetes.io/community/).

You can reach the maintainers of this project at:

- [Slack channel](https://kubernetes.slack.com/messages/apiserver-network-proxy)
- [Mailing list](https://groups.google.com/forum/#!forum/kubernetes-sig-cloud-provider)

### Code of conduct

Participation in the Kubernetes community is governed by the [Kubernetes Code of Conduct](code-of-conduct.md).

## Versioning and releases

As of the `0.28.0` release, the apiserver-network-proxy project is changing its versioning and release
process. Going forward the project will adhere to these rules:

* This project follows semantic versioning (eg `x.y.z`) for releases and tags.
* Tags indicate readiness for a release, and project maintainers will create corresponding releases.
* Releases and tags align with the Kubernetes minor release versions (the `y` in `x.y.z`). For instance,
  if Kubernetes releases version `1.99.0`, the corresponding release and tag for apiserver-network-proxy will be
  `0.99.0`.
* Branches will be created when the minor release version (the `y` in `x.y.z`) is increased, and follow the
  pattern of `release-x.y`. For instance, if version `0.99.0` has been released, the corresponding branch
  will be named `release-0.99`.
* Patch level versions for releases and tags will be updated when patches are applied to the specific release
  branch. For example, if patches must be applied to the `release-0.99` branch and a new release is created,
  the version will be `0.99.1`. In this manner the patch level version number (the `z` in `x.y.z`) may not
  match the Kubernetes patch level.

For Kubernetes version `1.28.0+`, we recommend using the tag that corresponds to the same minor version
number. For example, if you are working with Kubernetes version `1.99`, please utilize the latest `0.99`
tag and refer to the `release-0.99` branch. It is important to note that there may be disparities in the
patch level between apiserver-network-proxy and Kubernetes.

For Kubernetes version `<=1.27`, it is recommended to match apiserver-network-proxy server & client
minor release versions. With Kubernetes, this means:

* Kubernetes versions v1.26 through v1.27: `0.1.X` tags, `release-0.1` branch.
* Kubernetes versions v1.23 through v1.25: `0.0.X` tags, `release-0.0` branch.
* Kubernetes versions up to v1.23: apiserver-network-proxy versions up to `v0.0.30`.
  Refer to the kubernetes go.mod file for the specific release version.

## Build

Please make sure you have the REGISTRY and PROJECT_ID environment variables set.
For local builds these can be set to anything.
For image builds these determine the location of your image.
For GCE the registry should be gcr.io and PROJECT_ID should be the project you
want to use the images in.
Please ensure the go bin directory (usually `~/go/bin`) is in your `PATH`.

### Mockgen

The [```mockgen```](https://github.com/uber-go/mock) tool must be installed on your system.

Currently, we are using go.uber.org/mock/mockgen@v0.6.0

`go install go.uber.org/mock/mockgen@v0.6.0`

### Protoc

Proto definitions are compiled with `protoc`. Please ensure you have protoc installed ([Instructions](https://grpc.io/docs/languages/go/quickstart/)) and the `protoc-gen-go` and `protoc-gen-go-grpc` libraries at the appropriate version.

Currently, we are using protoc v36.2 (`libprotoc 36.2`)

Currently, we are using protoc-gen-go@v1.36.12
 
`go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12`

Currently, we are using protoc-gen-go-grpc@v1.6.2

`go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2`

### Local builds

```console
make clean
make certs
make gen
make build
```

### Build images

```console
make docker-build
```

## Certificate rotation

With `--enable-tls-certificate-reload`, the proxy server and agent reload their TLS certificate, key
and CA files when they change, without a restart. A change can take up to a minute to be picked up.
On Linux they watch the files and a Secret volume's `..data` symlink. On other platforms and for
other file layouts they rely on a poll. If a reload fails, the last valid files stay in use and
`tls_certificate_reload_failure_total` counts the failure.

## Adaptive dual credits

The server and agent negotiate adaptive dual credits by default. If either
peer is older or starts with `--credit-based-transport=false`, the pair
uses the legacy tunnel. The setting takes effect on new tunnels.

Each process reads the smallest finite `memory.max` in its visible Linux
cgroup v2 hierarchy at startup. No Kubernetes Downward API configuration
is required. Restart the process after resizing its container.

If no finite limit is readable (for example, on cgroup v1), optionally set
`KONNECTIVITY_MEMORY_LIMIT_BYTES` to the container limit in bytes, such as
`2147483648` for 2 GiB. This fallback never overrides a detected limit.

`--flow-stall-timeout` defaults to 60 seconds on both peers. A connection
with pending work and no progress for that interval is closed, releasing
its credits. Idle connections are unaffected. Set `--flow-stall-timeout=0`
on both peers to disable the timeout.

These limits cover DATA buffers, not total process memory.
Allow headroom for frontend queues, gRPC, TLS, sockets and Go runtime
overhead. `GOMEMLIMIT` is a separate soft runtime target.

### Connection admission and flow control

There is no fixed connection count. Each peer reserves two 4 KiB slots
per admitted connection: one for incoming DATA and one for a staged read.
HTTP CONNECT and agent socket reads start at 4 KiB and borrow buffers up
to 32 KiB from the local pool during bursts.
Each slot beyond the private window requires shared credit. The sender charges
DATA before sending and keeps no replay copy. Delivery updates for up to 128
connections share one control packet.

Each direction starts with a 4 MiB limit on outstanding DATA, not a 4 MiB
reservation. The receiver samples completed writes every 125 ms. After two
consecutive fast samples, it doubles the limit to 8 or 16 MiB if the latest
sample delivered at least half the current window. It halves the limit down
to 4 MiB when delivery falls below one eighth of the window. Shrinking the
window pauses new sends until outstanding DATA fits again.

On incoming DATA, the tunnel requests a refill from the process pool when
at most seven eighths of the sending connection's window remains available.
All connections on that tunnel share these grants. Unspent grants return
after 250 ms without borrowing.

With a container limit, one quarter funds dual-credit buffers. A quarter of
that budget is reserved for private windows and staged reads. For example,
a 1 GiB limit protects 64 MiB for 8,192 connections. New connections can
also use ungranted shared capacity.
Outstanding grants, including unused credits at a peer, remain charged until
returned or released. Closing a connection frees its window for reuse by
other connections or shared grants. If no limit is supplied, the shared pool
defaults to 64 MiB and there is no aggregate private-window cap. Exhausting
the shared pool leaves private windows usable. Exhausting the private budget
and all ungranted shared space rejects new dials without closing existing
connections.

Each receiver samples individual downstream writes, not the user's aggregate
bandwidth. A connection at the initial 4 MiB window with a backlog and less
than 64 KiB delivered in a 125 ms sample falls back to one private 4 KiB slot.
Its queued and in-flight DATA
remains charged until delivered or discarded on close. Writes repay borrowed
slots first. After four samples of progress with no backlog, the receiver
probes with a two-slot window, not the original 4 MiB window. It increases
the window gradually when more credit improves completed writes. If the
backlog persists without more delivery, it halves the window and backs off
before probing again. This allows a high-RTT reader to recover without
repeatedly granting a large window to a throttled reader.
Eligible senders compete for available credits one frame at a time.
This isolates stalls; it does not
enforce a rate limit or guarantee a fair split between streams.

On Linux, when a write to a dedicated socket stalls, the receiver samples
the socket's send queue (`TIOCOUTQ`). A decrease extends the stall deadline
on both peers without returning credits or promoting the connection. Credits
return when a write completes, so a slow reader can repay them in batches.
Both peers must support this feedback. Queue changes can be coarse, and TCP
acknowledgments need not mean an application read the data. Other platforms
and multiplexed gRPC frontends rely on completed writes and delivery feedback.

## Examples

The current examples run two actual services as well as a sample client on one end and a sample destination for
requests on the other.
- *Proxy service:* The proxy service takes the API server requests and forwards them appropriately.
- *Agent service:* The agent service connects to the proxy and then allows traffic to be forwarded to it.

### GRPC Client using mTLS Proxy with dial back Agent

```
Frontend client =HTTP over GRPC=> (:8090) proxy (:8091) <=GRPC= agent =HTTP=> http-test-server(:8000)
  |                                                               ^
  |                               Tunnel                          |
  +---------------------------------------------------------------+
```

- Start Simple test HTTP Server (Sample destination)
```console
./bin/http-test-server
```

- Start proxy service
```console
./bin/proxy-server --server-ca-cert=certs/frontend/issued/ca.crt --server-cert=certs/frontend/issued/proxy-frontend.crt --server-key=certs/frontend/private/proxy-frontend.key --cluster-ca-cert=certs/agent/issued/ca.crt --cluster-cert=certs/agent/issued/proxy-frontend.crt --cluster-key=certs/agent/private/proxy-frontend.key
```

- Start agent service
```console
./bin/proxy-agent --ca-cert=certs/agent/issued/ca.crt --agent-cert=certs/agent/issued/proxy-agent.crt --agent-key=certs/agent/private/proxy-agent.key
```

- Run client (mTLS enabled sample client)
```console
./bin/proxy-test-client --ca-cert=certs/frontend/issued/ca.crt --client-cert=certs/frontend/issued/proxy-client.crt --client-key=certs/frontend/private/proxy-client.key
```

### GRPC+UDS Client using Proxy with dial back Agent

```
Frontend client =HTTP over GRPC+UDS=> (/tmp/uds-proxy) proxy (:8091) <=GRPC= agent =HTTP=> SimpleHTTPServer(:8000)
  |                                                                            ^
  |                                     Tunnel                                 |
  +----------------------------------------------------------------------------+
```

- Start Simple test HTTP Server (Sample destination)
```console
./bin/http-test-server
```

- Start proxy service
```console
./bin/proxy-server --server-port=0 --uds-name=/tmp/uds-proxy --cluster-ca-cert=certs/agent/issued/ca.crt --cluster-cert=certs/agent/issued/proxy-frontend.crt --cluster-key=certs/agent/private/proxy-frontend.key
```

- Start agent service
```console
./bin/proxy-agent --ca-cert=certs/agent/issued/ca.crt --agent-cert=certs/agent/issued/proxy-agent.crt --agent-key=certs/agent/private/proxy-agent.key
```

- Run client (mTLS enabled sample client)
```console
./bin/proxy-test-client --proxy-port=0 --proxy-uds=/tmp/uds-proxy --proxy-host=""
```


### HTTP-Connect Client using mTLS Proxy with dial back Agent (Either curl OR test client)

```
Frontend client =HTTP-CONNECT=> (:8090) proxy (:8091) <=GRPC= agent =HTTP=> SimpleHTTPServer(:8000)
  |                                                             ^
  |                              Tunnel                         |
  +-------------------------------------------------------------+
```

- Start SimpleHTTPServer (Sample destination)
```console
./bin/http-test-server
```

- Start proxy service
```console
./bin/proxy-server --mode=http-connect --server-ca-cert=certs/frontend/issued/ca.crt --server-cert=certs/frontend/issued/proxy-frontend.crt --server-key=certs/frontend/private/proxy-frontend.key --cluster-ca-cert=certs/agent/issued/ca.crt --cluster-cert=certs/agent/issued/proxy-frontend.crt --cluster-key=certs/agent/private/proxy-frontend.key
```

- Start agent service
```console
./bin/proxy-agent --ca-cert=certs/agent/issued/ca.crt --agent-cert=certs/agent/issued/proxy-agent.crt --agent-key=certs/agent/private/proxy-agent.key
```

- Run client (mTLS & http-connect enabled sample client)
```console
./bin/proxy-test-client --mode=http-connect  --proxy-host=127.0.0.1 --ca-cert=certs/frontend/issued/ca.crt --client-cert=certs/frontend/issued/proxy-client.crt --client-key=certs/frontend/private/proxy-client.key
```

- Run curl client (curl using a mTLS http-connect proxy)
```console
curl -v -p --proxy-key certs/frontend/private/proxy-client.key --proxy-cert certs/frontend/issued/proxy-client.crt --proxy-cacert certs/frontend/issued/ca.crt --proxy-cert-type PEM -x https://127.0.0.1:8090  http://localhost:8000/success
```

### Running on kubernetes
See following [README.md](examples/kubernetes/README.md)

### Running on a local kubernetes cluster with `kind`
See this [README.md](examples/kind/README.md) for an example that creates a local kubernetes cluster using` kind` and
deploys the proxy agent on a worker node and the proxy server on a control plane node.

See this [README.md](examples/kind-multinode/README.md) for a similar example that creates a `kind` cluster with a 
user-configurable number of control plane and worker nodes and optionally sideloads custom proxy agent and server images.

### Tutorials

See this [Set up Konnectivity service](https://kubernetes.io/docs/tasks/extend-kubernetes/setup-konnectivity/) tutorial for
an example of the Konnectivity service providing a TCP level proxy for the control plane to cluster communication.

### Clients

`apiserver-network-proxy` components are intended to run as standalone binaries and should not be imported as a library. Clients communicating with the network proxy can import the `konnectivity-client` module.
