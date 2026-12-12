# Edit an order line

Run from the Rust checkout with Cargo and OpenSSL installed.

```sh
./examples/order-line-editor/run.sh
./examples/order-line-editor/run.sh 7
```

The editor opens an order line with quantity 2. It prints the protected JSON received by the client (`Loaded`), the edited request (`Submitted`), and the result of saving the change (`Saved`). The default new quantity is 5. Pass a positive 32-bit integer to choose another quantity.

The client sends back the original `_secureDocRef`. The service reads it with an existing-object policy, checks the stored version, and advances the version before returning a fresh reference. Each launch starts with a new in-memory order. The launcher generates a temporary key for that process or uses the supplied `TEAQL_SECURE_DOC_REF_KEY`.
