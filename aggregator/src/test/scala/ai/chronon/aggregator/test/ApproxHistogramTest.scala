package ai.chronon.aggregator.test

import ai.chronon.aggregator.base.{ApproxHistogram, ApproxHistogramIr}
import junit.framework.TestCase
import org.junit.Assert._

import java.util
import scala.util.ScalaJavaConversions.{JMapOps, MapOps}

class ApproxHistogramTest extends TestCase {
  def testHistogram(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts = (1L to 3).map(i => i.toString -> i).toMap
    val ir = makeIr(approxHistogram, counts)

    assertTrue(!ir.isApprox)
    assertTrue(ir.sketch.isEmpty)
    assertEquals(toHashMap(counts), approxHistogram.finalize(ir))
  }

  def testSketch(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts = (1L to 4).map(i => i.toString -> i).toMap
    val expected = counts.toSeq.sortBy(_._2).reverse.take(3).toMap
    val ir = makeIr(approxHistogram, counts)

    assertTrue(ir.isApprox)
    assertTrue(ir.histogram.isEmpty)
    assertEquals(toHashMap(expected), approxHistogram.finalize(ir))
  }

  def testMergeSketches(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts1: Map[String, Long] = Map("5" -> 5L, "4" -> 4, "2" -> 2, "1" -> 1)
    val counts2: Map[String, Long] = Map("6" -> 6L, "4" -> 4, "2" -> 2, "1" -> 1)

    val ir1 = makeIr(approxHistogram, counts1)
    val ir2 = makeIr(approxHistogram, counts2)

    assertTrue(ir1.isApprox)
    assertTrue(ir2.isApprox)

    val ir = approxHistogram.merge(ir1, ir2)
    assertEquals(toHashMap(
                   Map(
                     "4" -> 8,
                     "6" -> 6,
                     "5" -> 5
                   )),
                 approxHistogram.finalize(ir))
    assertTrue(ir.isApprox)
    assertTrue(ir.histogram.isEmpty)
  }

  def testMergeHistograms(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts1: Map[String, Long] = Map("4" -> 4L, "2" -> 2)
    val counts2: Map[String, Long] = Map("3" -> 3L, "2" -> 2)

    val ir1 = makeIr(approxHistogram, counts1)
    val ir2 = makeIr(approxHistogram, counts2)

    assertTrue(!ir1.isApprox)
    assertTrue(!ir2.isApprox)

    val ir = approxHistogram.merge(ir1, ir2)

    assertEquals(toHashMap(
                   Map(
                     "2" -> 4,
                     "4" -> 4,
                     "3" -> 3
                   )),
                 approxHistogram.finalize(ir))
    assertTrue(!ir.isApprox)
    assertTrue(ir.sketch.isEmpty)
  }

  def testMergeHistogramsToSketch(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts1: Map[String, Long] = Map("4" -> 4L, "3" -> 3)
    val counts2: Map[String, Long] = Map("2" -> 2L, "1" -> 1)

    val ir1 = makeIr(approxHistogram, counts1)
    val ir2 = makeIr(approxHistogram, counts2)

    assertTrue(!ir1.isApprox)
    assertTrue(!ir2.isApprox)

    val ir = approxHistogram.merge(ir1, ir2)

    assertEquals(toHashMap(
                   Map(
                     "4" -> 4,
                     "3" -> 3,
                     "2" -> 2
                   )),
                 approxHistogram.finalize(ir))

    assertTrue(ir.isApprox)
    assertTrue(ir.histogram.isEmpty)
  }

  def testMergeSketchAndHistogram(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts1: Map[String, Long] = Map("5" -> 5L, "3" -> 3, "2" -> 2, "1" -> 1)
    val counts2: Map[String, Long] = Map("2" -> 2L)

    val ir1 = makeIr(approxHistogram, counts1)
    val ir2 = makeIr(approxHistogram, counts2)

    assertTrue(ir1.isApprox)
    assertTrue(!ir2.isApprox)

    val ir = approxHistogram.merge(ir1, ir2)

    assertEquals(toHashMap(
                   Map(
                     "5" -> 5,
                     "2" -> 4,
                     "3" -> 3
                   )),
                 approxHistogram.finalize(ir))
    assertTrue(ir.isApprox)
    assert(ir.histogram.isEmpty)
  }

  def testMergeHistogramAndSketch(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts1: Map[String, Long] = Map("2" -> 2L)
    val counts2: Map[String, Long] = Map("5" -> 5L, "3" -> 3, "2" -> 2, "1" -> 1)

    val ir1 = makeIr(approxHistogram, counts1)
    val ir2 = makeIr(approxHistogram, counts2)
    val ir2Before = approxHistogram.finalize(approxHistogram.clone(ir2))

    assertTrue(!ir1.isApprox)
    assertTrue(ir2.isApprox)

    val ir = approxHistogram.merge(ir1, ir2)

    assertEquals(toHashMap(
                   Map(
                     "5" -> 5,
                     "2" -> 4,
                     "3" -> 3
                   )),
                 approxHistogram.finalize(ir))
    assertTrue(ir.isApprox)
    assert(ir.histogram.isEmpty)
    // merge may only mutate ir1
    assertEquals(ir2Before, approxHistogram.finalize(ir2))
  }

  def testNormalizeHistogram(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts = (1L to 3).map(i => i.toString -> i).toMap
    val ir = makeIr(approxHistogram, counts)
    assertTrue(ir.histogram.isDefined)

    val normalized = approxHistogram.denormalize(approxHistogram.normalize(ir))
    assertEquals(ir, normalized)
  }

  def testNormalizeSketch(): Unit = {
    val approxHistogram = new ApproxHistogram[String](3)
    val counts = (1L to 4).map(i => i.toString -> i).toMap
    val expected = counts.toSeq.sortBy(_._2).reverse.take(3).toMap
    val ir = makeIr(approxHistogram, counts)
    assertTrue(ir.sketch.isDefined)

    val normalized = approxHistogram.denormalize(approxHistogram.normalize(ir))
    assertEquals(expected, approxHistogram.finalize(normalized).toScala)
  }

  // -0.0 and 0.0 are distinct keys in the exact histogram's Java map and in the sketch, so every path keeps their counts.
  def testSignedZerosStayDistinct(): Unit = {
    def histogram(approxHistogram: ApproxHistogram[java.lang.Double], values: Double*) =
      values.tail.foldLeft(approxHistogram.prepare(values.head))((ir, v) => approxHistogram.update(ir, v))
    val zeros = Seq(0.0, -0.0, 0.0, -0.0, 0.0)

    val exact = new ApproxHistogram[java.lang.Double](3)
    assertEquals(toHashMap(Map("0.0" -> 3L, "-0.0" -> 2L)), exact.finalize(histogram(exact, zeros: _*)))
    assertEquals(toHashMap(Map("0.0" -> 3L, "-0.0" -> 2L, "1.0" -> 1L)),
                 exact.finalize(exact.merge(histogram(exact, zeros: _*), histogram(exact, 1.0))))

    // three distinct values exceed k = 2, so the histogram becomes a sketch
    val sketched = new ApproxHistogram[java.lang.Double](2)
    val ir = histogram(sketched, zeros :+ 1.0: _*)
    assertTrue(ir.isApprox)
    assertEquals(toHashMap(Map("0.0" -> 3L, "-0.0" -> 2L)), sketched.finalize(ir))
  }

  def toHashMap[T](map: Map[T, Long]): util.HashMap[T, Long] = new util.HashMap[T, Long](map.toJava)

  def makeIr[T](agg: ApproxHistogram[T], counts: Map[T, Long]): ApproxHistogramIr[T] = {
    val values = counts.toSeq.sortBy(_._2)

    var ir = agg.prepare(values.head._1)

    (1L until values.head._2).foreach(_ => ir = agg.update(ir, values.head._1))

    values.tail.foreach({
      case (k, v) =>
        (1L to v).foreach(_ => {
          ir = agg.update(ir, k)
        })
    })

    ir
  }
}
