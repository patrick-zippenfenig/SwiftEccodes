import Foundation
import SwiftEccodes
import Testing

struct SingleMessageTests {
    private func fixture(_ name: String) throws -> Data {
        let directory = URL(fileURLWithPath: #filePath).deletingLastPathComponent().deletingLastPathComponent()
        return try Data(contentsOf: directory.appendingPathComponent(name))
    }

    @Test func unalignedMessage() throws {
        var data = Data([0])
        data.append(try fixture("simple_bitmap.grib"))
        let values = try data.withUnsafeBytes { (bytes: UnsafeRawBufferPointer) in
            try SwiftEccodes.getMessage(memory: UnsafeRawBufferPointer(rebasing: bytes.dropFirst())).getFloat()
        }
        #expect(values.count == 6)
        #expect(values[1].isNaN && values[2] == -2.5 && values[5] == 3.25)
    }

    @Test func rejectsInvalidFramingAndMultipleFields() throws {
        let single = try fixture("simple_bitmap.grib")
        // One physical GRIB2 message containing U and V wind fields.
        let wind = try fixture("two_field_wind.grib")
        var invalidSection = single
        invalidSection[16] = 0xff
        for data in [Data(), Data(single.dropLast()), invalidSection, single + single, wind] {
            try data.withUnsafeBytes { bytes in
                #expect(throws: EccodesError.self) { try SwiftEccodes.getMessage(memory: bytes) }
            }
        }
    }

    @Test func independentConcurrentHandles() async throws {
        let small = try fixture("simple_bitmap.grib")
        let large = try fixture("bitmap_runs.grib")
        try await withThrowingTaskGroup(of: Void.self) { group in
            for i in 0..<64 {
                group.addTask {
                    let useSmall = i.isMultiple(of: 2)
                    let data = useSmall ? small : large
                    let values = try data.withUnsafeBytes { bytes in
                        try SwiftEccodes.getMessage(memory: bytes).getDouble()
                    }
                    #expect(values.count == (useSmall ? 6 : 30))
                    #expect(values.last == (useSmall ? 3.25 : 30))
                }
            }
            try await group.waitForAll()
        }
    }
}
