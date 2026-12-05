package com.bryzek.util.invariant

import com.bryzek.util.Query
import helpers.BaseSpec

import java.sql.Connection

class InvariantRunnerSpec extends BaseSpec {

  private def query(name: String) = Invariant(name, Query("select 1"))
  private def detailed(name: String) = InvariantWithDetails(name, Query("select 'x'"))

  /** Answers each `withConnection` with the next step instead of running its block, so a spec
    * decides what the count and the examples do without a database. The runner asks for the count
    * first and the examples second.
    */
  private class ScriptedConnections(steps: (() => Any)*) extends InvariantConnections {
    private val remaining = steps.iterator
    var calls: Int = 0

    override def withConnection[A](block: Connection => A): A = {
      calls += 1
      remaining.next()().asInstanceOf[A]
    }
  }

  /** Spends real time without sleeping, so a recorded duration has something to include. */
  private def spend(millis: Long): Unit = {
    val until = System.currentTimeMillis() + millis
    while (System.currentTimeMillis() < until) {}
  }

  private def only(connections: InvariantConnections, invariant: InvariantQuery): InvariantResult = {
    new InvariantRunner(connections).executeAll(Seq(invariant)) match {
      case Seq(result) => result
      case other => fail(s"expected one result, got $other")
    }
  }

  "a count of zero never runs the examples query" in {
    val connections = new ScriptedConnections(() => 0L)
    only(connections, detailed("green")) mustBe a[InvariantResult.ZeroCount]
    connections.calls mustBe 1
  }

  "a red check reports its count and examples" in {
    val connections = new ScriptedConnections(() => 3L, () => Seq("b", "a"))
    only(connections, detailed("red")) match {
      case r: InvariantResult.ErrorsFound =>
        r.count mustBe 3L
        r.examples mustBe Some(Seq("a", "b"))
      case other => fail(s"expected ErrorsFound, got $other")
    }
  }

  "a red check with no detail query has no examples to fail on" in {
    val connections = new ScriptedConnections(() => 3L)
    only(connections, query("red")) match {
      case r: InvariantResult.ErrorsFound => r.examples mustBe None
      case other => fail(s"expected ErrorsFound, got $other")
    }
    connections.calls mustBe 1
  }

  "a failed count is that check's failure, with the original error" in {
    val boom = new RuntimeException("relation does not exist")
    only(new ScriptedConnections(() => throw boom), detailed("broken")) match {
      case r: InvariantResult.Failure => r.error mustBe boom
      case other => fail(s"expected Failure, got $other")
    }
  }

  "a failed examples query is that check's failure, and keeps the count and the cause" in {
    val cancelled = new java.sql.SQLException("canceling statement due to statement timeout", "57014")
    only(new ScriptedConnections(() => 3L, () => throw cancelled), detailed("red")) match {
      case r: InvariantResult.Failure =>
        r.error.getCause mustBe cancelled
        r.error.getMessage must include("Found 3 violation(s)")
        r.error.getMessage must include("canceling statement due to statement timeout")
      case other => fail(s"expected Failure, got $other")
    }
  }

  "a failed examples query leaves the other checks in the run reporting" in {
    val connections = new ScriptedConnections(
      () => 3L,
      () => throw new RuntimeException("boom"),
      () => 0L
    )
    new InvariantRunner(connections)
      .executeAll(Seq(detailed("red"), detailed("green")))
      .map(r => r.invariant.name -> r.getClass.getSimpleName) mustBe Seq(
      "red" -> "Failure",
      "green" -> "ZeroCount"
    )
  }

  "a red check's duration includes its examples" in {
    val connections = new ScriptedConnections(
      () => 3L,
      () => {
        spend(50)
        Seq("a")
      }
    )
    only(connections, detailed("red")).durationMillis must be >= 50L
  }

  "a failed examples query's duration includes the time it took to fail" in {
    val connections = new ScriptedConnections(
      () => 3L,
      () => {
        spend(50)
        throw new RuntimeException("boom")
      }
    )
    only(connections, detailed("red")).durationMillis must be >= 50L
  }

  "clampExampleLimit bounds what any caller can ask for" in {
    InvariantRunner.clampExampleLimit(0) mustBe 1
    InvariantRunner.clampExampleLimit(-10) mustBe 1
    InvariantRunner.clampExampleLimit(25) mustBe 25
    InvariantRunner.clampExampleLimit(InvariantRunner.MaxExampleLimit + 1) mustBe InvariantRunner.MaxExampleLimit
    InvariantRunner.clampExampleLimit(InvariantRunner.DefaultExampleLimit) mustBe InvariantRunner.DefaultExampleLimit
  }

  // ISS-264291: 0.2.53 put the ceiling on a default argument, which removed the one-argument
  // clampExampleLimit and the two-argument executeAll from the bytecode. play-core, compiled against
  // 0.2.52, still called them, so a consumer raising this pin failed every sweep with NoSuchMethodError.
  "keep the JVM signatures a library compiled before the ceiling existed calls" in {
    InvariantRunner.getClass.getMethod("clampExampleLimit", classOf[Int]).getReturnType mustBe classOf[Int]
    classOf[InvariantRunner].getMethod("executeAll", classOf[Seq[?]], classOf[Int]).getReturnType mustBe
      classOf[Seq[?]]
    classOf[InvariantRunner].getMethod("executeAll$default$2").getReturnType mustBe classOf[Int]
  }

  "clampExampleLimit gives the sweep ceiling only to a caller that names it" in {
    InvariantRunner.MaxExampleLimit mustBe 100
    InvariantRunner.SweepExampleLimit mustBe 1000
    InvariantRunner.clampExampleLimit(InvariantRunner.SweepExampleLimit) mustBe InvariantRunner.MaxExampleLimit
    InvariantRunner.clampExampleLimit(0, ExampleCeiling.Sweep) mustBe 1
    InvariantRunner.clampExampleLimit(500, ExampleCeiling.Sweep) mustBe 500
    InvariantRunner.clampExampleLimit(InvariantRunner.SweepExampleLimit, ExampleCeiling.Sweep) mustBe
      InvariantRunner.SweepExampleLimit
    InvariantRunner.clampExampleLimit(InvariantRunner.SweepExampleLimit + 1, ExampleCeiling.Sweep) mustBe
      InvariantRunner.SweepExampleLimit
  }

  /** The examples a red check reports when its detail query answers `rows` rows. */
  private def examplesOf(rows: Int, requested: Int, ceiling: ExampleCeiling): Seq[String] = {
    val connections = new ScriptedConnections(() => rows.toLong, () => (1 to rows).map(i => f"row-$i%05d").toList)
    new InvariantRunner(connections).executeAll(Seq(detailed("red")), requested, ceiling) match {
      case Seq(r: InvariantResult.ErrorsFound) => r.examples.getOrElse(fail("expected examples"))
      case other => fail(s"expected one ErrorsFound, got $other")
    }
  }

  // ISS-264248: the sweep files one issue per check, and that issue owns only the rows it lists.
  "a caller naming the sweep ceiling gets up to that many examples" in {
    examplesOf(rows = 108, requested = 1000, ExampleCeiling.Sweep).size mustBe 108
    examplesOf(rows = 1000, requested = 1000, ExampleCeiling.Sweep).size mustBe 1000
  }

  "a caller naming the sweep ceiling that asks for more is clamped to it" in {
    examplesOf(rows = 1500, requested = 5000, ExampleCeiling.Sweep).size mustBe InvariantRunner.SweepExampleLimit
  }

  "a caller naming no ceiling stays at the standard one" in {
    examplesOf(rows = 108, requested = 1000, ExampleCeiling.Standard).size mustBe InvariantRunner.MaxExampleLimit
    val connections = new ScriptedConnections(() => 108L, () => (1 to 108).map(i => s"row-$i").toList)
    new InvariantRunner(connections).executeAll(Seq(detailed("red")), 1000) match {
      case Seq(r: InvariantResult.ErrorsFound) => r.examples.map(_.size) mustBe Some(InvariantRunner.MaxExampleLimit)
      case other => fail(s"expected one ErrorsFound, got $other")
    }
  }

  // ISS-13029: this is the whole reason a detail query may not carry a top-level `order by`.
  // Ordering the fetched strings costs nothing -- at most MaxExampleLimit of them, already in
  // memory -- while ordering in sql makes the runner's own `limit` unreachable and turns a sample
  // into a full scan with a disk spill.
  "orderExamples sorts the sample after the limit rather than in sql" in {
    InvariantRunner.orderExamples(Seq("c", "a", "b")) mustBe Seq("a", "b", "c")
    InvariantRunner.orderExamples(Seq("club-2 x", "club-1 y", "club-1 a")) mustBe Seq(
      "club-1 a",
      "club-1 y",
      "club-2 x"
    )
    InvariantRunner.orderExamples(Nil) mustBe Nil
    InvariantRunner.orderExamples(Seq("only")) mustBe Seq("only")
  }

  "sorted puts failures first, then errors, then successes" in {
    val ok = InvariantResult.ZeroCount(query("a_ok"), 1)
    val errors = InvariantResult.ErrorsFound(query("b_errors"), 1, 5, None)
    val failed = InvariantResult.Failure(query("c_failed"), 1, new RuntimeException("boom"))

    InvariantResult.sorted(Seq(ok, errors, failed)).map(_.invariant.name) mustBe Seq(
      "c_failed",
      "b_errors",
      "a_ok"
    )
  }

  "sorted puts the slowest first within a group, then breaks ties by name" in {
    val slow = InvariantResult.ZeroCount(query("slow"), 500)
    val fast = InvariantResult.ZeroCount(query("fast"), 1)
    val tiedB = InvariantResult.ZeroCount(query("B_tied"), 1)

    InvariantResult.sorted(Seq(fast, tiedB, slow)).map(_.invariant.name) mustBe Seq("slow", "B_tied", "fast")
  }
}
