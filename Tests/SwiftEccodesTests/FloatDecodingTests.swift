import Foundation
import SwiftEccodes
import Testing

struct FloatDecodingTests {
    private func firstMessage(_ name: String) throws -> GribMessage {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .deletingLastPathComponent().appendingPathComponent(name)
        return try #require(SwiftEccodes.getMessages(fileName: file.path, multiSupport: true).first)
    }

    @Test func bitmapAndBufferReuse() throws {
        let message = try firstMessage("simple_bitmap.grib")
        let sentinel = message.get(attribute: "missingValue")
        var values = [Float](repeating: 42, count: 6)
        try message.loadFloat(into: &values)
        #expect(values[0] == 1 && values[1].isNaN && values[2] == -2.5)
        #expect(values[3] == 0 && values[4].isNaN && values[5] == 3.25)
        #expect(message.get(attribute: "missingValue") == sentinel)
        let doubles = try message.getDouble()
        #expect(doubles[1].isNaN && doubles[4].isNaN)
        #expect(doubles[2] == -2.5 && doubles[5] == 3.25)
        #expect(message.get(attribute: "missingValue") == sentinel)
    }

    @Test func packedBitmapRuns() throws {
        // One hole before a full byte forces an overlapping move. An empty
        // byte and a partial final byte exercise both fill and padding.
        let message = try firstMessage("bitmap_runs.grib")
        let expected: [Double] = [
            1, 2, .nan, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
            .nan, .nan, .nan, .nan, .nan, .nan, .nan, .nan, 25, .nan, 27, 28, .nan, 30
        ]
        var values = [Float](repeating: 42, count: expected.count)
        try message.loadFloat(into: &values)
        #expect(values.elementsEqual(expected) { $0 == Float($1) || ($0.isNaN && $1.isNaN) })
        let doubles = try message.getDouble()
        #expect(doubles.elementsEqual(expected) { $0 == $1 || ($0.isNaN && $1.isNaN) })
    }

    @Test(arguments: [UInt8(0xff), UInt8(0)])
    func inconsistentBitmap(_ mask: UInt8) throws {
        let file = URL(fileURLWithPath: #filePath).deletingLastPathComponent()
            .deletingLastPathComponent().appendingPathComponent("simple_bitmap.grib")
        var data = try Data(contentsOf: file)
        let message = try firstMessage("simple_bitmap.grib")
        let offset = try #require(message.getLong(attribute: "offsetSection6"))
        data[offset + 6] = mask
        try data.withUnsafeBytes { bytes in
            let messages = try SwiftEccodes.getMessages(memory: bytes, multiSupport: false)
            let malformed = try #require(messages.first)
            #expect(throws: EccodesError.self) { try malformed.getFloat() }
            #expect(throws: EccodesError.self) { try malformed.getDouble() }
        }
    }

    @Test func coordinateIteratorUsesNaNWithoutChangingSentinel() throws {
        let message = try firstMessage("soil_moisture_with_nans.grib")
        let sentinel = message.get(attribute: "missingValue")
        let iterator = try message.iterateCoordinatesAndValues()
        #expect(message.get(attribute: "missingValue") == sentinel)
        let values = iterator.map { $0.value }
        #expect(values.count == 72960)
        #expect(values.filter { $0.isNaN }.count == 48334)
        #expect(values[0].isNaN)
        #expect(values[2984] == 0.1549)
    }

    @Test(arguments: ["test.grib", "soil_moisture_with_nans.grib"])
    func jpegWithAndWithoutBitmap(_ name: String) throws {
        let message = try firstMessage(name)
        let expected = try message.getDouble()
        var values = try message.getFloat()
        #expect(values.count == 72960)
        #expect(values.elementsEqual(expected) { $0 == Float($1) || ($0.isNaN && $1.isNaN) })
        let small = try firstMessage("simple_bitmap.grib")
        try small.loadFloat(into: &values)
        #expect(values.count == 6 && values[4].isNaN)
    }
}
