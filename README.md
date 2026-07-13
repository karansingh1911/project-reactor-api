# 🚀 Project Reactor Playground

A hands-on learning project for exploring **Project Reactor**, the reactive programming library used by **Spring WebFlux**.

The goal of this repository is not to build an application, but to understand Reactor by writing small, focused examples and validating behavior using **JUnit** and **StepVerifier**.

Every concept is accompanied by code, experiments, and observations.

---

# 📖 Why this project?

Reactive programming can be difficult to understand from theory alone.

This repository serves as my personal playground where I:

- Experiment with Reactor operators
- Understand how publishers and subscribers interact
- Learn through unit tests
- Document observations and behavior
- Build intuition before using Reactor in production Spring Boot applications

---

# 🛠 Tech Stack

- Java 21
- Spring Boot
- Project Reactor
- Reactor Test (StepVerifier)
- JUnit 5
- Maven

---

# 📚 Topics Covered

## Mono

- `Mono.just()`
- `Mono.empty()`
- `Mono.error()`
- `subscribe()`
- `then()`
- `map()`
- `flatMap()`
- `zip()`
- `concatWith()`
- `delayElement()`
- Logging using `.log()`

---

## Flux

- `Flux.just()`
- `Flux.fromIterable()`
- `subscribe()`
- `delayElements()`
- `blockLast()`
- `concat()`
- `concatWith()`

---

## Reactor Operators

### Transformation

- `map()`
- `flatMap()`
- `transform()`

### Combining

- `concat()`
- `concatWith()`
- `zip()`

### Side-effect Operators

- `doOnNext()`
- `doOnSubscribe()`
- `doOnComplete()`
- `doOnTerminate()`
- `doOnError()`

### Utility

- `log()`

---

# 🧪 Testing

Every important concept is verified using **StepVerifier**.

Examples include:

- Verifying emitted values
- Verifying completion
- Verifying emission count
- Testing transformed Flux
- Testing flattened publishers

Example:

```java
StepVerifier.create(fluxService.tranformFlux())
        .expectNext("THREE")
        .verifyComplete();
```