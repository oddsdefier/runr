# Run one job on Google Colab

Use a paid plan that permits worker jobs and keep a positive compute balance.
Check [Google's restrictions](https://research.google.com/colaboratory/faq.html#limitations-and-restrictions) before running a job.
A balance check cannot confirm your plan's terms.

The controller requests a fresh machine for one job. The machine never joins Tailscale.
The job runs directly on the machine. Keep Drive and notebook secrets disconnected.
Use a job that needs neither Docker nor a database service.

## Sign in on the controller

[Set up the controller](../README.md#set-up-the-controller). Install [Google's Colab CLI](https://github.com/googlecolab/google-colab-cli) with uv.

```sh
uv tool install google-colab-cli==0.8.1
colab usage
```

On a server without a keyring, use the Google Cloud CLI for sign-in instead.
Run these commands in a private terminal. Keep sign-in codes private.

```sh
gcloud auth application-default login \
  --scopes=openid,https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/userinfo.email,https://www.googleapis.com/auth/colaboratory
colab --auth=adc usage
```

The launcher detects the default credentials file or `GOOGLE_APPLICATION_CREDENTIALS`.
Use `--auth adc` or `--auth oauth2` to select a login.

## Start a job

Print the test workflow offline. This command selects the dedicated `colab-widget` label.

```sh
runr-colab alex/widget --workflow
```

[Queue the workflow](../README.md#queue-a-test-job), then run the launcher on the controller.

```sh
runr-colab alex/widget
```

An empty queue skips Colab. The launcher checks repository access and the compute balance before it requests a machine.
The example uses a CPU. Pass `--gpu T4` (or `L4`, `G4`, `A100`) for a GPU runtime, or set `"gpu": true` in a [named pool](../README.md#customize-a-temporary-worker) (which defaults to `G4`).
For a private team or organization repository with forking disabled, add `--trusted-writer LOGIN`.
The launcher checks the queue again before registration.
It uploads the registration file and removes the remote copy before the runner starts.

Keep the terminal open. The launcher allows five minutes for preparation and 45 minutes for execution.
It requests shutdown when the command ends. Google can reclaim a machine during a job.

If cleanup fails, check active sessions immediately. An active session can consume compute units.
Replace `SESSION` with the name the launcher printed. Use the same login as before.

```sh
colab --auth=adc stop -s SESSION
colab --auth=adc usage
```

For a keyring login, omit `--auth=adc`. Check the job result and unused runners in GitHub.

## Use the notebook by hand

Only use this option if you want to transfer a private file yourself.
Check your plan and balance first. Manual mode skips the automatic balance check.

1. Open [Colab.ipynb](Colab.ipynb) in a new private runtime.
2. Queue a job with the Colab label.
3. Run the following command on the controller.

```sh
runr-colab alex/widget --manual --output "$HOME/job.json"
```

Wait for the file to finish writing. Run the notebook cell once and select your file.
It contains executable worker code and a private registration. Only accept your own file.
The notebook checks the worker checksum against this copy of runr.
Delete the runtime and all copies of the file after use, even if the job fails.
