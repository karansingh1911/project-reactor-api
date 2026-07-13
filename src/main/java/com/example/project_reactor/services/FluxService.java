package com.example.project_reactor.services;

import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.function.Function;

@Service
public class FluxService {

    //creating flux using just
    public void fluxServiceUse(){
        System.out.println("This service is for testing Flux API.");
    }

    // use .empty() for creating a flux which emits empty value
    public Flux<String> getFlux(){ // there are 4 items in this flux

        return Flux.just("one", "two","three","four").filter(string-> string.length()>3);
    }

    // NOTE: the .map() from reactor doesn't need Terminal operator, when .subscribe() runs, lazy behavior can be observed!
    // creating flux from iterable(list,set,anything....)
    public Flux<String> getFluxFromList(){
        List<String> fruits = List.of("mango","apple");
        return Flux.fromIterable(fruits).map(String::toUpperCase);
    }

    // creating Flux<T> using .flatMap()
    // flatMap maps each item into another Publisher, then flattens those Publishers into one stream.
    //NOTE: flatMap does not preserve the order of the original elements. It subscribes to inner publishers concurrently and
    // emits values as soon as they become available. For example, if processing "Dubey" finishes before "karan", its characters may appear first.
    public Flux<String> getFlatFlux(){
        Flux<String> names= Flux.just("karan","Ayush","Dubey");
        return names.flatMap(name->Flux.just(name.split(""))).log(); // .concatMap() preserves order unlike .flatMap()
    }

    // transform operator
    public Flux<String> tranformFlux(){
        // creating a computation pipeline
        Function<Flux<String>,Flux<String>> transformer =
                whateverFluxPassed-> whateverFluxPassed.map(String::toUpperCase).filter(each-> each.length()>4);
        //applying that pipeline to a flux by passing that pipeline into the method .transform()
        return getFlux().transform(transformer); // should return Flux<"THREE"> only
    }

    //concat operator : synchronous,  use merge and mergeWith for async emission of values from the Publisher
    public Flux<String> concatManyFlux(){
        return Flux.concat(getFlux(),getFluxFromList()); //2+2
    }
    // .doOnNext(): do some side-effect before next .onNext()  and .doOnSubscribe()
    public Flux<String> doOperatorsTesting(){
       return  getFluxFromList().doOnNext(value-> System.out.println(value+ "has been emmited just now "))
               .doOnSubscribe(value->System.out.println("Yay! we just subscribed to the fruits flux")).doFinally(anything->System.out.println("Terminated emission")); //
        // doOnNext
        // takes a
        // consumer(means we can do
        // sideEffects)
    }





}
