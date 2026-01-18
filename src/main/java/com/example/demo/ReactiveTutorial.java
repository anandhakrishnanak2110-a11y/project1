package com.genuinecoder.learnreactiveprogramming;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.util.function.Tuple2;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class ReactiveTutorial {

    private Mono<String> testMono() {
        return Mono.just("Java");
    }

    private Flux<String> testFlux() {
        List<String> programmingLanguages = List.of("Java", "Cpp", "Rust", "Dart");
        return Flux.fromIterable(programmingLanguages);
    }

    private Flux<String> testMap() {
        Flux<String> flux = Flux.just("Java", "Cpp", "Rust", "Dart");
        return flux
                .map(s -> s.toUpperCase(Locale.ROOT));
    }

    private Flux<String> testFlatMap() {
        Flux<String> flux = Flux.just("Java", "Cpp", "Rust", "Dart");
        return flux
                .flatMap(s -> Mono.just(s.toUpperCase(Locale.ROOT)));
    }

    private Flux<String> testBasicSkip() {
        Flux<String> flux = Flux.just("Java", "Cpp", "Rust", "Dart")
                .delayElements(Duration.ofSeconds(1));
        //flux.skip(2);
        //return flux.skip(Duration.ofMillis(2010));
        return flux.skipLast(2);
    }

    private Flux<Integer> testComplexSkip() {
        Flux<Integer> flux = Flux.range(1, 20);
        return flux.skipUntil(integer -> integer == 30);
    }

    private Flux<Integer> testConcat() {
        Flux<Integer> flux1 = Flux.range(1, 20);
        Flux<Integer> flux2 = Flux.range(101, 20);
        Flux<Integer> flux3 = Flux.range(1001, 20);
        return Flux.concat(flux3, flux2, flux1);
    }

    private Flux<Integer> testMerge() {
        Flux<Integer> flux1 = Flux.range(1, 20)
                .delayElements(Duration.ofMillis(500));
        Flux<Integer> flux2 = Flux.range(101, 20)
                .delayElements(Duration.ofMillis(500));

        return Flux.merge(flux1, flux2);
    }

    private Flux<Tuple2<Integer, Integer>> testZip() {
        Flux<Integer> flux1 = Flux.range(1, 10)
                .delayElements(Duration.ofMillis(500));
        Flux<Integer> flux2 = Flux.range(101, 20)
                .delayElements(Duration.ofMillis(500));
        return Flux.zip(flux1, flux2);
    }

    private Flux<Tuple2<Integer, Integer>> testComplexZip() {
        Flux<Integer> flux = Flux.range(1, 10)
                .delayElements(Duration.ofMillis(500));
        Mono<Integer> mono = Mono.just(1);
        return Flux.zip(flux, mono);
    }

    private Mono<List<Integer>> testCollect() {
        Flux<Integer> flux = Flux.range(1, 10)
                .delayElements(Duration.ofMillis(1000));
        return flux.collectList();
    }

    private Flux<List<Integer>> testBuffer() {
        Flux<Integer> flux = Flux.range(1, 10)
                .delayElements(Duration.ofMillis(1000));
        return flux.buffer(Duration.ofMillis(3_100));
    }

    private Mono<Map<Integer, Integer>> testMapCollection() {
        //a, a*a
        //5, 25
        //6, 36
        Flux<Integer> flux = Flux.range(1, 10);
        return flux.collectMap(integer -> integer , integer -> integer * integer);
    }


    public static void main(String[] args) throws InterruptedException {
        ReactiveTutorial reactiveTutorial = new ReactiveTutorial();

        reactiveTutorial.testMapCollection()
                .subscribe(System.out::println);


//        Thread.sleep(30_000);
    }
}
