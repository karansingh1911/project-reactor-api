package com.example.project_reactor;

import com.example.project_reactor.services.FluxService;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import reactor.core.CoreSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.function.Tuple2;

import java.time.Duration;

@SpringBootTest
class ProjectReactorApplicationTests {
    @Autowired
    private FluxService fluxService;

	@Test
    void contextLoads(){
    }


    @Test
    void monoTesting() throws InterruptedException {
//        mono1.subscribe(new Subscriber<String>() { // subscriber subscribes to the publisher using subscribe()
//            @Override
//            public void onSubscribe(Subscription subscription) {
//
//            }
//
//            @Override
//            public void onNext(String s) {
//
//            }
//
//            @Override
//            public void onError(Throwable throwable) {
//
//            }
//
//            @Override
//            public void onComplete() {
//
//            }
//        });


        // mono either contains no value or contains one value
        Mono<String> mono1 = Mono.just("This is the value present in the mono")
                .log(); // publisher with inbuilt logging attached to it for its internal method calls
//        mono1.subscribe(System.out::println);  // consumed mono by subscribing

        Mono<String> errorMono = Mono.error(new RuntimeException("Error occurred"));
//        errorMono.subscribe(str-> System.out.println("The published has been subscribed to and the error has been published"+str));

        // internally .then ignores the .onNext() and directly jumps to .onComplete()
        Mono<String> thenMono = mono1.then(errorMono);

//        thenMono.subscribe(System.out::println);

        // Mono.zip() -> merges monos and provides mono of tuple
        // Mono.withZip() -> combines the result from this mono and another mono   [return type is TupleN]
        Mono<Tuple2<String, String>> combinedMono=Mono.zip(mono1,errorMono);
//        combinedMono.subscribe(combinedMonoValue->{
//            System.out.println(combinedMonoValue.getT1());
//            System.out.println(combinedMonoValue.getT2());
//        });

        // .map applies synchronous function;   returns value
        Mono<String> mono1Copy = mono1.map( String::toUpperCase);
        mono1Copy.subscribe(System.out::println);

        // .flatMap applies asynchronous function;  returns Mono<R>.
       Mono<String> mono1CopyLowerCase= mono1Copy.flatMap(mono1Value->
            Mono.just(mono1Value).map( String::toUpperCase));

        mono1CopyLowerCase.subscribe(System.out::println);
        System.out.println("--------------------------------------------------------------");
        // .concat method,  .delay -> emits next value with delay in ms
        Flux<String> flux= mono1Copy.concatWith(mono1).log().delayElements(Duration.ofSeconds(3));
        flux.subscribe(System.out::println);
        Thread.sleep(Duration.ofSeconds(5));

//        System.out.println(Thread.currentThread().getName()+ "main thread is terminated");

        System.out.println("########################-FLUX-####################################");

        Flux<String> stringFlux= Flux.just("K","A","R","A","N")
                .delayElements(Duration.ofSeconds(1));
//        stringFlux.subscribe(System.out::println);
        stringFlux.doOnNext(System.out::println).blockLast(); // this will make sure JVM doesn't die until this thread finishes






    }


    @Test
    void fluxTesting(){
        fluxService.getFlux().subscribe(System.out::println);
    }

    @Test
    void fluxFromListTesting(){
        fluxService.getFluxFromList().subscribe(System.out::println);
    }

    @Test
    void testfluxUsingStepVerifier(){
        Flux<String> flux=fluxService.getFlux();
        // if totalCount of onNext() happening = 4, then pass this test
        StepVerifier.create(flux)
                .expectNextCount(4).verifyComplete();
    }

    @Test
    void getFlatFlux(){
        Flux<String> flux=fluxService.getFlatFlux();
        StepVerifier.create(flux).expectNextCount(15).verifyComplete();

    }

    @Test
    void tranformFlux(){
        Flux<String> stringFlux = fluxService.tranformFlux();
        StepVerifier.create(stringFlux).expectNext("THREE").verifyComplete();
    }

    @Test
    void concatManyFlux(){
        Flux<String> stringFlux = fluxService.concatManyFlux().log();
        StepVerifier.create(stringFlux).expectNextCount(4).verifyComplete();

    }

    @Test
    void doOperatorsTesting(){
        Flux<String> f= fluxService.doOperatorsTesting().log();
        StepVerifier.create(f).expectNext("MANGO","APPLE").verifyComplete();
    }


}
