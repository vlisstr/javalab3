# Лабораторна робота №3 — нескінченні потоки, Optional та Stream Gatherers

**Дисципліна:** Технології розробки на платформі Java (КПІ ім. Ігоря Сікорського)
**Студент:** ПІБ, група ХХ-ХХ  <!-- TODO: заповнити -->

## Опис проєкту

Варіант V=1: **Телеметрія IoT-пристроїв у реальному часі**.

Сервіс `TelemetryStreamAnalyzer` (пакет `ua.kpi.comsys.streams`) обробляє потенційно нескінченний потік `Stream<SensorMetric>`:

| Метод | Як працює на нескінченному потоці |
|---|---|
| `findFirstAnomaly` | `filter` за `deviceId` та `value > criticalThreshold` → `findFirst()` (коротке замикання), результат — `Optional` |
| `streamActiveMetrics` | `dropWhile(value <= normalThreshold)` → `limit(maxCount)` |
| `calculateMovingAverages` | власний `Gatherer` (`MovingAverageGatherer`), створений через `Gatherer.ofSequential` |

**Кастомний Gatherer.** Стан — вікно (`ArrayDeque`) останніх `windowSize` значень потрібного `metricType`, їхня сума та лічильник виданих результатів. Для кожного нового значення видається середнє по вікну (поки вікно не заповнене — по наявних значеннях). Після `outputLimit` результатів інтегратор повертає `false`, і потік припиняє читання джерела.

**Optional.** Перевірки аргументів побудовані на `Optional.ofNullable(...).filter(...).orElseThrow(...)`; ніде не використовується `get()` без перевірки.

**Валідація.** `null`-потік, `null`/порожній `deviceId` чи `metricType`, `NaN`-порогі, `windowSize <= 0`, `outputLimit <= 0`, `maxCount < 0` → `IllegalArgumentException`.

Тести використовують нескінченні джерела `Stream.iterate(...)` та `Stream.generate(...)`, а клас тестів позначено `@Timeout(2)`, що підтверджує відсутність зависань.

```
gradle/libs.versions.toml               — Version Catalog (JUnit 5, JaCoCo)
build.gradle.kts                        — конфігурація збірки
src/main/java/ua/kpi/comsys/streams/    — реалізація
src/test/java/ua/kpi/comsys/streams/    — юніт-тести (JUnit 5)
```

## Розрахунок варіанта

```
V = N mod 3
N = ______   (номер залікової книжки)   <!-- TODO -->
V = ______ mod 3 = 1
```

## Вимоги

- Java 25 (Stream Gatherers — стабільний API починаючи з Java 24). Якщо JDK 25 не встановлено, Gradle завантажить його автоматично.
- Gradle окремо встановлювати не потрібно — використовується Gradle Wrapper.

## Збірка та запуск тестів

Linux / macOS:

```bash
./gradlew build
./gradlew test
```

Windows:

```bat
gradlew.bat test
```

Звіт тестів: `build/reports/tests/test/index.html`, звіт покриття (JaCoCo): `build/reports/jacoco/test/html/index.html`.
