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
