package com.bryzek.util.invariant

import anorm.SqlParser

import java.sql.Connection
import scala.util.{Failure, Success, Try}

/** The connection source the runner executes through.
  *
  * Every application already has one of these — a decorated Play `Database` — and this is the
  * one method the runner needs of it, so the lib stays free of Play and of any one application's
  * database wiring.
  */
trait InvariantConnections {
  def withConnection[A](block: Connection => A): A
}

/** The bound a caller's example limit is clamped to.
  *
  * `Standard` is what the API and the scheduled email get. `Sweep` is for the caller that files an
  * issue per failing check and needs that issue to list every row the check reported: it is a
  * higher bound, never none, and only a caller that names it gets it. Either way the detail query
  * is limited and unordered (ISS-13029); its count wrapper scans every violating row already, so
  * a limit above the count costs at most one more pass of the same predicate.
  */
enum ExampleCeiling(val limit: Int) {
  case Standard extends ExampleCeiling(100)
  case Sweep extends ExampleCeiling(1000)
}

object InvariantRunner {

  /** What a caller that expresses no preference gets — enough to see the shape of a failure in an
    * email or a terminal without dumping a whole table into it.
    */
  val DefaultExampleLimit: Int = 10

  /** The hard server-side ceiling every caller gets unless it names [[ExampleCeiling.Sweep]]. An
    * investigating session needs the whole failing population, not a sample of it (a 45-row failure
    * whose visible 10 covered 4 of 7 clubs is what motivated this), but the detail query still has
    * to be bounded.
    */
  val MaxExampleLimit: Int = ExampleCeiling.Standard.limit

  /** The ceiling a caller that names [[ExampleCeiling.Sweep]] is clamped to: enough for an issue
    * filed for a check to list, and so own, every row the check reported, where 100 split one
    * cause over 108 rows into three filings. ISS-264248
    */
  val SweepExampleLimit: Int = ExampleCeiling.Sweep.limit

  /** Every path into `executeAll` goes through this, so no caller — API parameter, scheduled
    * email, sweep, or a future one — can ask the database for an unbounded detail query, and none
    * can ask for zero examples either. The ceiling is one of a closed set, never a number a caller
    * supplies.
    */
  def clampExampleLimit(requested: Int, ceiling: ExampleCeiling): Int =
    math.min(math.max(requested, 1), ceiling.limit)

  /** [[clampExampleLimit]] at [[ExampleCeiling.Standard]].
    *
    * AN OVERLOAD, NEVER A DEFAULT ON `ceiling`: a library compiled against a release before the
    * ceiling existed (play-core) calls `clampExampleLimit(int)` by its JVM signature, and a default
    * argument compiles to a two-argument method only, so that caller fails with NoSuchMethodError the
    * moment a consumer raises this pin. ISS-264291
    */
  def clampExampleLimit(requested: Int): Int = clampExampleLimit(requested, ExampleCeiling.Standard)

  /** The examples are ordered HERE, in Scala, after the limit — never by the detail query.
    *
    * A detail query that ends in `order by <expr>` makes the `limit` this runner appends
    * unreachable: the sort key is an expression over the outer relation, so Postgres puts a
    * blocking Sort of the whole scanned relation underneath any semi join in the predicate and the
    * sample can no longer stop at the first violating row. Measured on a million-row fixture of
    * `court_reserve.sales_details`, `limit 1` went from 1.8s (merge semi join, early stop) to 6.7s
    * (external merge sort, 350MB spilled to disk, then a million index probes); in production the
    * same ordering took one check's probe route from 4.5-12.5s to 31-58s, past the 30s deadline
    * every reader of it uses. The cost lands only while the check is RED, which is exactly when
    * the examples are wanted.
    *
    * Sorting the fetched strings instead buys the readable, repeatable output an `order by 1` was
    * reaching for at no cost to the plan: there are at most [[SweepExampleLimit]] of them, and they
    * are already in memory. It cannot make the SAMPLE deterministic — an unordered `limit` picks
    * an arbitrary subset either way — so what it fixes is how the sample READS, not which rows it
    * holds. ISS-13029
    */
  def orderExamples(examples: Seq[String]): Seq[String] = examples.sorted
}

/** Executes invariants and reports what each one found.
  *
  * Which invariants to run — and which to skip, snoozed or otherwise — is the application's
  * decision and arrives as the argument. Everything downstream of the results (email, API
  * response) is the application's too.
  */
class InvariantRunner(connections: InvariantConnections) {

  /** Every invariant measured, its examples clamped to [[ExampleCeiling.Standard]]. Its JVM signature
    * is the one libraries compiled before the ceiling existed call, so it stays an overload of its
    * own ([[InvariantRunner.clampExampleLimit]] says why). ISS-264291
    */
  def executeAll(
    invariants: Seq[InvariantQuery],
    exampleLimit: Int = InvariantRunner.DefaultExampleLimit
  ): Seq[InvariantResult] = executeAll(invariants, exampleLimit, ExampleCeiling.Standard)

  def executeAll(
    invariants: Seq[InvariantQuery],
    exampleLimit: Int,
    ceiling: ExampleCeiling
  ): Seq[InvariantResult] = {
    val limit = InvariantRunner.clampExampleLimit(exampleLimit, ceiling)
    InvariantResult.sorted(invariants.map(execute(_, limit)))
  }

  /** One invariant's whole measurement: the count and, when the count is not zero, the examples.
    *
    * Nothing either query throws leaves this method, so one check's failure is that check's result
    * and the other checks in the run still report. The duration is read after the last query this
    * check ran, which is what it cost, examples included.
    */
  private def execute(i: InvariantQuery, limit: Int): InvariantResult = {
    val start = System.currentTimeMillis()
    def duration = System.currentTimeMillis() - start

    Try {
      connections.withConnection { c =>
        i.queryCount.as(SqlParser.long(1).single)(using c)
      }
    } match {
      case Success(count) if count == 0 => InvariantResult.ZeroCount(i, duration)
      case Success(count) =>
        Try(fetchExamples(i, limit)) match {
          case Success(examples) => InvariantResult.ErrorsFound(i, duration, count, examples)
          case Failure(ex) => InvariantResult.Failure(i, duration, new InvariantExamplesException(count, ex))
        }
      case Failure(ex) => InvariantResult.Failure(i, duration, ex)
    }
  }

  private def fetchExamples(invariant: InvariantQuery, limit: Int): Option[Seq[String]] = {
    invariant.queryDetails.map { q =>
      // The `take` holds the bound in the result as well as in the sql, so what a caller is
      // handed never exceeds what it was clamped to, whatever the connection answers.
      val rows = connections.withConnection { c => q.limit(limit).as(SqlParser.str(1).*)(using c) }
      InvariantRunner.orderExamples(rows.take(limit))
    }
  }
}
