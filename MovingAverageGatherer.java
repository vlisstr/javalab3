package ua.kpi.comsys.streams;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.stream.Gatherer;

/**
 * Кастомна проміжна операція: ковзне середнє для метрик одного типу.
 *
 * <p>Стан гатерера — вікно з останніх {@code windowSize} значень заданого {@code metricType}
 * та лічильник уже виданих результатів. Для кожного нового значення потрібного типу
 * видається середнє по поточному вікну (на початку, поки вікно ще не заповнене, —
 * середнє по наявних значеннях). Після {@code outputLimit} результатів інтегратор
 * повертає {@code false} і цим зупиняє (коротко замикає) нескінченний потік.
 */
final class MovingAverageGatherer {

    private MovingAverageGatherer() {
    }

    /** Змінний стан, що живе протягом однієї обробки потоку. */
    private static final class State {
        private final Deque<Double> window = new ArrayDeque<>();
        private double sum;
        private int emitted;
    }

    static Gatherer<SensorMetric, ?, Double> of(String metricType, int windowSize, int outputLimit) {
        // Інтегратор навмисно НЕ greedy (Integrator.of, а не ofGreedy): greedy-інтегратор
        // оголошує, що ніколи не зупиняє потік, і тоді return false ігнорується —
        // на нескінченному джерелі обробка зависла б назавжди.
        return Gatherer.ofSequential(
                State::new,
                Gatherer.Integrator.of((state, metric, downstream) -> {
                    if (metric == null || !metricType.equals(metric.metricType())) {
                        return !downstream.isRejecting();
                    }
                    state.window.addLast(metric.value());
                    state.sum += metric.value();
                    if (state.window.size() > windowSize) {
                        state.sum -= state.window.removeFirst();
                    }
                    boolean accepted = downstream.push(state.sum / state.window.size());
                    state.emitted++;
                    return accepted && state.emitted < outputLimit;
                }));
    }
}
