package org.apache.flinkx.api.serializer

import org.apache.flink.api.common.typeutils.base.array.StringArraySerializer
import org.apache.flink.api.common.typeutils.base.{IntSerializer, StringSerializer}
import org.apache.flink.api.common.typeutils.{TypeSerializer, TypeSerializerSnapshot}
import org.apache.flink.api.java.typeutils.runtime.NullableSerializer
import org.apache.flink.core.memory.{DataInputDeserializer, DataOutputSerializer}
import org.apache.flinkx.api.TestUtils.evolutionOf
import org.apache.flinkx.api.serializer.ScalaCaseClassSerializerSnapshotTest._
import org.apache.flinkx.api.serializer.SnapshotTestUtil.savepointed
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ScalaCaseClassSerializerSnapshotTest extends AnyFlatSpec with Matchers {

  "CaseClassSerializer.snapshotConfiguration" should "produce a ScalaCaseClassSerializerSnapshot" in {
    serializerOf(stringSer).snapshotConfiguration() should be(a[ScalaCaseClassSerializerSnapshot[_]])
  }

  "resolveSchemaCompatibility" should "be compatibleAsIs when the schema is unchanged" in {
    val registered = serializerOf(stringSer, intSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer, intSer))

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
    val registered = serializerOf(stringSer, nullable(intSer)).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer, intSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("compatibleAfterMigration")
  }

  it should "be compatibleAfterMigration when a field is no longer @nullable and its serializer supports null" in {
    val registered = serializerOf(stringSer, intSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(nullable(stringSer), intSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("compatibleAfterMigration")
  }

  it should "be incompatible when a field is no longer @nullable and its serializer doesn't support null" in {
    val registered = serializerOf(stringSer, intSer).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer, nullable(intSer)))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be incompatible when a field becomes @nullable and changes type" in {
    val registered = serializerOf(stringSer, nullable(intSer)).snapshotConfiguration()
    val restored   = savepointed[Evolved](serializerOf(stringSer, stringSer))

    registered.resolveSchemaCompatibility(restored) shouldBe Symbol("incompatible")
  }

  it should "be incompatible when the class name differs" in {
    val registered = serializerOf(stringSer).snapshotConfiguration()
    // A snapshot of a different class is erased to the same raw type at runtime, the way Flink sees it.
    val restored = savepointed[Other](
      new CaseClassSerializer[Other](evolutionOf(classOf[Other]), false, Some(Array("a")), Array(stringSer))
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
    in.readInt() should be(4)                        // snapshot format version
    in.readUTF() should be(classOf[Evolved].getName) // outer snapshot: class name
    in.readInt() should be(0)                        // schema version, since snapshot format version 4
    in.readBoolean() should be(false)                // immutability, since snapshot format version 3
    StringArraySerializer.INSTANCE.deserialize(in) should be(Array("a")) // field names, since snapshot format version 4
  }

  "a snapshot written before release 2.4.0" should "restore a serializer reading the fields by position" in {
    val out = new DataOutputSerializer(1024)
    out.write(writtenBefore240(serializerOf(stringSer, intSer)))
    serializerOf(stringSer, intSer).serialize(Evolved("x", 1), out)

    val in       = new DataInputDeserializer(out.getCopyOfBuffer)
    val restored = TypeSerializerSnapshot.readVersionedSnapshot[Evolved](in, getClass.getClassLoader)

    serializerOf(stringSer, intSer).snapshotConfiguration().resolveSchemaCompatibility(restored) shouldBe Symbol(
      "compatibleAsIs"
    )
    val restoredSerializer = restored.restoreSerializer().asInstanceOf[CaseClassSerializer[Evolved]]
    restoredSerializer.fieldNames shouldBe None
    restoredSerializer.deserialize(in) shouldBe Evolved("x", 1)
  }

  // A state not registered again keeps the restored serializer, which the next savepoint snapshots
  it should "be written again in the same format by the serializer it restores" in {
    val restored =
      new CaseClassSerializer[Evolved](evolutionOf(classOf[Evolved]), false, None, Array(stringSer, intSer))
    val out = new DataOutputSerializer(1024)
    TypeSerializerSnapshot.writeVersionedSnapshot(out, restored.snapshotConfiguration())

    out.getCopyOfBuffer shouldBe writtenBefore240(serializerOf(stringSer, intSer))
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

  "a field made @nullable" should "be migrated from the former data" in {
    val from = serializerOf(stringSer, intSer)
    val to   = serializerOf(stringSer, nullable(intSer))

    migrated(Evolved("x", 1), from, to) should be(Evolved("x", 1))
  }

  "a field no longer @nullable" should "be migrated from the former data holding null" in {
    val from = serializerOf(nullable(stringSer), intSer)
    val to   = serializerOf(stringSer, intSer)

    migrated(Evolved(null, 1), from, to) should be(Evolved(null, 1))
  }

  /** Writes the record with the former serializer, then migrates it to the current serializer as Flink does. */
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

  /** The snapshot of the given serializer, as 2.3.x wrote it: the snapshot format version 3 records only the class name
    * and the immutability.
    */
  def writtenBefore240(serializer: CaseClassSerializer[_]): Array[Byte] = {
    val current  = new DataOutputSerializer(1024)
    val snapshot = serializer.snapshotConfiguration()
    snapshot.writeSnapshot(current)
    val in          = new DataInputDeserializer(current.getCopyOfBuffer)
    val magicNumber = in.readInt()
    in.readInt() // Snapshot format version
    val className = in.readUTF()
    in.readInt() // Schema version
    val isCaseClassImmutable = in.readBoolean()
    StringArraySerializer.INSTANCE.deserialize(in) // Field names
    val nestedSnapshots = new Array[Byte](in.available())
    in.readFully(nestedSnapshots)

    val out = new DataOutputSerializer(1024)
    out.writeUTF(snapshot.getClass.getName)
    out.writeInt(snapshot.getCurrentVersion)
    out.writeInt(magicNumber)
    out.writeInt(3)
    out.writeUTF(className)
    out.writeBoolean(isCaseClassImmutable)
    out.write(nestedSnapshots)
    out.getCopyOfBuffer
  }

  case class Evolved(a: String, b: Int = 0)
  case class Other(a: String)

  val stringSer: TypeSerializer[_] = StringSerializer.INSTANCE
  val intSer: TypeSerializer[_]    = IntSerializer.INSTANCE

  /** The serializer of a @nullable field whose serializer doesn't support null. */
  def nullable(serializer: TypeSerializer[_]): TypeSerializer[_] = NullableSerializer.wrap(serializer, true)

  def serializerOf(fieldSerializers: TypeSerializer[_]*): CaseClassSerializer[Evolved] =
    new CaseClassSerializer[Evolved](
      evolutionOf(classOf[Evolved]),
      false,
      Some(Array("a", "b").take(fieldSerializers.length)),
      fieldSerializers.toArray
    )

}
