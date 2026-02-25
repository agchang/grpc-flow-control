## Usage

```
brew install gradle
```

```
# server sleeps 500ms on every onNext()
./run.sh runServer --args="500"
```

```
# spawns 10 "clients" that send ~1MB
./run.sh runClient --args="1048576 10"
```
