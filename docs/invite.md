# Invite a worker over Tailscale

Use this setup when the controller cannot open an SSH connection to the worker.
Both machines need Tailscale. Allow the worker to reach the controller's temporary TCP port.
Keep other tailnet access narrow.

[Configure the controller](../README.md#set-up-the-controller) and install OpenSSL.
Use a dedicated x86-64 or arm64 Linux worker with Python 3.12.
[Install runr](../README.md#install) on the worker too.
Keep the controller's credentials and pool file on the controller.

## Check the worker

```sh
runr probe
```

Compare the reported resources with the [job requirements](../README.md#customize-a-temporary-worker).
For Docker jobs, check local Docker access, BuildKit and [network rules](ssh.md#use-a-prepared-host).

## Send one invitation

On the controller, [queue a job](../README.md#queue-a-test-job) and run the offer command.
For a private team or organization repository with forking disabled, add `--trusted-writer LOGIN`.

```sh
runr offer alex/widget --output "$HOME/worker.invite"
```

Keep the command running. Transfer the invitation through a trusted private channel.
Anyone who gets the file and can reach the port can claim it.
The first compatible worker has ten minutes to connect.
The controller then checks the queue every 30 seconds for up to ten minutes.

On the worker, choose one command after setting the file permissions.

```sh
chmod 600 "$HOME/worker.invite"
runr join --file "$HOME/worker.invite"
```

For a fresh disposable machine without Docker, use native mode instead.
The job can read accessible files and reach the machine's network.
Discard the machine after the job. The flag records your choice and leaves disposal to you.

```sh
chmod 600 "$HOME/worker.invite"
runr join --mode native --disposable --file "$HOME/worker.invite"
```

Delete both copies of the invitation after use.
If the connection fails, check GitHub for an unused runner before issuing another invitation.
Use a new filename for the next offer.
