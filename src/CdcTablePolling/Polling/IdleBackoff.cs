namespace CdcTablePolling.Polling;

/// <summary>
/// Пауза перед следующим опросом после ПУСТОГО результата.
///
/// Зачем это вообще нужно: читатель не получает событий, он спрашивает сам. Без паузы
/// при пустой таблице цикл превращается в busy-poll (SELECT + проверка за доли мс —
/// сотни-тысячи запросов в секунду в PostgreSQL ради ничего).
///
/// Почему не «просто лестница» и почему есть гейт по времени:
/// на ровной нагрузке очередь выглядит пустой не только в простое. Writer коммитит
/// пачками (50 msg/s при batchSize=50 — одна транзакция в секунду), и до коммита
/// строки не видны читателю ещё и из-за отсечки transaction_id &lt; pg_snapshot_xmin.
/// Если на каждом таком пустом опросе поднимать ступень, лестница успевает дойти до
/// потолка как раз к коммиту: замер дал e2e p50 108 мс и p95 191 мс (против 61/104 мс
/// у прежнего фиксированного интервала 100 мс) — пауза превращалась в латентность.
///
/// Поэтому лестница включается ТОЛЬКО после <see cref="ActiveWindow"/> тишины:
///  * данные читались меньше 2 с назад — поток активен, пустой опрос ждёт 10 мс
///    (запрос стоит 0.3-0.8 мс, это на порядок дешевле задержки);
///  * тишина дольше 2 с — подписка реально простаивает, включается лестница
///    50 → 100 → 150 → 200 мс (потолок), чтобы не крутить SELECT вхолостую.
/// Любая непустая пачка сбрасывает ступень и окно активности.
/// </summary>
internal sealed class IdleBackoff
{
    /// <summary>Полная лестница пауз (для конфигурационного эха и документации), мс.</summary>
    public static readonly int[] LadderMs = [10, 50, 100, 150, 200];

    /// <summary>Пауза пустого опроса при активном потоке, мс.</summary>
    public const int ActiveDelayMs = 10;

    /// <summary>Окно «поток активен» с момента последних прочитанных данных.</summary>
    public static readonly TimeSpan ActiveWindow = TimeSpan.FromSeconds(2);

    // Ступени для реального простоя: 10 мс уже отдаются в активном окне, поэтому
    // лестница простоя начинается с 50 мс.
    private static readonly int[] IdleStepsMs = LadderMs[1..];

    private int _step;

    /// <summary>Текущая пауза (для снимка состояния), мс.</summary>
    public int CurrentDelayMs(TimeSpan sinceLastData) =>
        sinceLastData < ActiveWindow ? ActiveDelayMs : IdleStepsMs[Math.Min(_step, IdleStepsMs.Length - 1)];

    /// <summary>
    /// Пауза для следующего пустого опроса. <paramref name="sinceLastData"/> — сколько
    /// прошло с момента, когда читатель последний раз получил непустую пачку.
    /// </summary>
    public int NextDelayMs(TimeSpan sinceLastData)
    {
        if (sinceLastData < ActiveWindow)
        {
            _step = 0;
            return ActiveDelayMs;
        }

        var delay = IdleStepsMs[Math.Min(_step, IdleStepsMs.Length - 1)];
        if (_step < IdleStepsMs.Length - 1)
            _step++;
        return delay;
    }

    /// <summary>Сброс к первой ступени: данные появились.</summary>
    public void Reset() => _step = 0;
}
