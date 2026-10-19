package org.apache.flinkx.api.serializer

import org.apache.flink.api.common.typeutils.base.array.StringArraySerializer
import org.apache.flink.api.common.typeutils.base.{IntSerializer, StringSerializer}
import org.apache.flink.api.common.typeutils.{TypeSerializer, TypeSerializerSnapshot}
import org.apache.flink.api.java.typeutils.runtime.NullableSerializer
import org.apache.flink.core.memory.{DataInputDeserializer, DataOutputSerializer}
import org.apache.flinkx.api.evolution.Evolutions
import org.apache.flinkx.api.serializer.ScalaCaseClassSerializerSnapshotTest._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ScalaCaseClassSerializerSnapshotTest extends AnyFlatSpec with Matchers {

  "CaseClassSerializer.snapshotConfiguration" should "produce a ScalaCaseClassSerializerSnapshot" in {
    serializerOf(stringSer).snapshotConfiguration() should be(a[ScalaCaseClassSerializerSnapshot[_]])
  }

  "resolveSchemaCompatibility" should "be compatibleAsIs when the schema is unchanged" in {
    val registered = serializerOf(stringSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("compatibleAsIs")
  }

  it should "be incompatible when a field is appended to the end without @added" in {
    val registered = serializerOf(stringSer, intSer).snapshotConfiguration() // new code: 2 fields
    val restored   = savepointed[Evolved](serializerOf(stringSer))           // savepoint: 1 field

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be incompatible when a field is removed" in {
    val registered = serializerOf(stringSer).snapshotConfiguration()       // new code: 1 field
    val restored   = savepointed[Evolved](serializerOf(stringSer, intSer)) // savepoint: 2 fields

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be incompatible when a shared leading field changes type" in {
    val registered = serializerOf(intSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be compatibleAfterMigration when a field becomes @nullable" in {
    val registered = serializerOf(nullable(intSer)).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(intSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("compatibleAfterMigration")
  }

  it should "be compatibleAfterMigration when a field is no longer @nullable and its serializer supports null" in {
    val registered = serializerOf(stringSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(nullable(stringSer)))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("compatibleAfterMigration")
  }

  it should "be incompatible when a field is no longer @nullable and its serializer doesn't support null" in {
    val registered = serializerOf(intSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(nullable(intSer)))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be incompatible when a field becomes @nullable and changes type" in {
    val registered = serializerOf(nullable(intSer)).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be incompatible when the class name differs" in {
    val registered = serializerOf(stringSer).snapshotConfiguration()
    // A snapshot of a different class is erased to the same raw type at runtime, the way Flink sees it.
    val restored = savepointed[Other](
      new CaseClassSerializer[Other](Evolutions.get(classOf[Other], 0), false, Array("a"), Array(stringSer))
    )
      .asInstanceOf[TypeSerializerSnapshot[Evolved]]

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  // Guards that we still emit the exact byte layout CompositeTypeSerializerSnapshot used to write, so savepoints taken
  // before this snapshot stopped extending it keep restoring unchanged.
  "the snapshot wire format" should "start with the composite magic number, outer version and class name" in {
    val out = new DataOutputSerializer(1024)
    serializerOf(stringSer).snapshotConfiguration().writeSnapshot(out)

    val in = new DataInputDeserializer(out.getSharedBuffer)
    in.readInt() should be(911108)                   // CompositeTypeSerializerSnapshot.MAGIC_NUMBER
    in.readInt() should be(4)                        // outer-snapshot version
    in.readUTF() should be(classOf[Evolved].getName) // outer snapshot: class name
    in.readInt() should be(0)                        // schema version, since outer-snapshot version 4
    in.readBoolean() should be(false)                // immutability, since outer-snapshot version 3
    StringArraySerializer.INSTANCE.deserialize(in) should be(Array("a")) // field names, since version 4
  }

  it should "round-trip through writeSnapshot/readSnapshot" in {
    val original = serializerOf(stringSer, intSer).snapshotConfiguration()

    val out = new DataOutputSerializer(1024)
    original.writeSnapshot(out)

    val restored = new ScalaCaseClassSerializerSnapshot[Evolved]()
    restored.readSnapshot(
      original.getCurrentVersion,
      new DataInputDeserializer(out.getSharedBuffer),
      getClass.getClassLoader
    )

    restored.restoreSerializer().asInstanceOf[CaseClassSerializer[Evolved]].getArity should be(2)
    original.resolveSchemaCompatibility(restored) shouldBe Symbol("compatibleAsIs")
  }

  "a field made @nullable" should "be migrated from the old data" in {
    val from = serializerOf(stringSer, intSer)
    val to   = serializerOf(stringSer, nullable(intSer))

    migrated(Evolved("x", 1), from, to) should be(Evolved("x", 1))
  }

  "a field no longer @nullable" should "be migrated from the old data holding null" in {
    migrated(Evolved(null), from = serializerOf(nullable(stringSer)), to = serializerOf(stringSer)) should be(
      Evolved(null)
    )
  }

  /** Writes the record with the old serializer, then migrates it to the new serializer the way Flink does. */
  private def migrated(
      record: Evolved,
      from: CaseClassSerializer[Evolved],
      to: CaseClassSerializer[Evolved]
  ): Evolved = {
    val out = new DataOutputSerializer(1024)
    TypeSerializerSnapshot.writeVersionedSnapshot(out, from.snapshotConfiguration())
    from.serialize(record, out)
    val in              = new DataInputDeserializer(out.getSharedBuffer)
    val restoredOldSnap = TypeSerializerSnapshot.readVersionedSnapshot[Evolved](in, getClass.getClassLoader)
    to.snapshotConfiguration().resolveSchemaCompatibility(restoredOldSnap) shouldBe Symbol("compatibleAfterMigration")

    val migratedOut = new DataOutputSerializer(1024)
    to.serialize(restoredOldSnap.restoreSerializer().deserialize(in), migratedOut)
    to.deserialize(new DataInputDeserializer(migratedOut.getSharedBuffer))
  }

}

object ScalaCaseClassSerializerSnapshotTest {

  case class Evolved(a: String, b: Int = 0)
  case class Other(a: String)

  val stringSer: TypeSerializer[_] = StringSerializer.INSTANCE
  val intSer: TypeSerializer[_]    = IntSerializer.INSTANCE

  /** The serializer of a @nullable field whose serializer doesn't support null. */
  def nullable(serializer: TypeSerializer[_]): TypeSerializer[_] = NullableSerializer.wrap(serializer, true)

  def serializerOf(fieldSerializers: TypeSerializer[_]*): CaseClassSerializer[Evolved] =
    new CaseClassSerializer[Evolved](
      Evolutions.get(classOf[Evolved], 0),
      false,
      Array("a", "b").take(fieldSerializers.length),
      fieldSerializers.toArray
    )

  /** Writes the serializer's snapshot then reads it back, the way a savepoint does. */
  def savepointed[T](serializer: TypeSerializer[_]): TypeSerializerSnapshot[T] =
    savepointedSnapshot[T](serializer.snapshotConfiguration())

  /** Writes a snapshot then reads it back, the way a savepoint does. */
  def savepointedSnapshot[T](snapshot: TypeSerializerSnapshot[_]): TypeSerializerSnapshot[T] = {
    val out = new DataOutputSerializer(1024 * 1024)
    TypeSerializerSnapshot.writeVersionedSnapshot(out, snapshot)
    val in = new DataInputDeserializer(out.getSharedBuffer)
    TypeSerializerSnapshot.readVersionedSnapshot[T](in, getClass.getClassLoader)
  }

}
