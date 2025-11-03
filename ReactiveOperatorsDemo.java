import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class ReactiveOperatorsDemo {

    public static void main(String[] args) throws InterruptedException {

        System.out.println("=== MAP ===");
        Flux.just(1, 2, 3, 4, 5)
                .map(i -> i * 2)
                .subscribe(System.out::println);

        System.out.println("\n=== FILTER ===");
        Flux.range(1, 10)
                .filter(i -> i % 2 == 0)
                .subscribe(System.out::println);

        System.out.println("\n=== FLATMAP ===");
        Flux.just("A", "B", "C")
                .flatMap(letter -> Flux.just(letter + "1", letter + "2"))
                .subscribe(System.out::println);

        System.out.println("\n=== REDUCE ===");
        Mono<Integer> sum = Flux.range(1, 5)
                .reduce((a, b) -> a + b);
        sum.subscribe(result -> System.out.println("Sum = " + result));

        System.out.println("\n=== MERGE ===");
        Flux<String> flux1 = Flux.just("A", "B", "C").delayElements(java.time.Duration.ofMillis(200));
        Flux<String> flux2 = Flux.just("1", "2", "3").delayElements(java.time.Duration.ofMillis(300));
        Flux.merge(flux1, flux2)
                .subscribe(System.out::println);

        Thread.sleep(2000); // wait for merge output to finish

        System.out.println("\n=== ZIP ===");
        Flux<String> letters = Flux.just("A", "B", "C");
        Flux<Integer> numbers = Flux.just(1, 2, 3);
        Flux.zip(letters, numbers, (l, n) -> l + n)
                .subscribe(System.out::println);

        System.out.println("\n=== CONCAT ===");
        Flux<String> first = Flux.just("X", "Y");
        Flux<String> second = Flux.just("Z");
        Flux.concat(first, second)
                .subscribe(System.out::println);
    }
}
