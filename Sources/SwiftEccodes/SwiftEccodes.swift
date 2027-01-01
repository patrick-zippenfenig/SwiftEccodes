import CEccodes
import Foundation


public enum EccodesError: Error {
    case cannotOpenFile(filename: String)
    case cannotGetData
    case invalidGribFileTrailingMessage7777IsMissing
    case expectedSingleField
    case newFromMessageFailed
    case newFromMultiMessageFailed(error: Int32)
    case newFromFileFailed(error: Int32)
}

public enum EccodesNamespace: String {
    case ls
    case parameter
    case statistics
    case time
    case geography
    case vertial
    case mars
    case all = ""
}


/// Contains function to read grib messages
public struct SwiftEccodes {
    /// Eccodes grib context might not be thread safe.
    fileprivate static let gribContextLock = Lock()
    
    /// Open a file and return all messages. Load the entire file into memory.
    public static func getMessages(fileName: String, multiSupport: Bool) throws -> [GribMessage] {
        guard let fileHandle = FileHandle(forReadingAtPath: fileName) else {
            throw EccodesError.cannotOpenFile(filename: fileName)
        }
        return try Self.getMessages(fileHandle: fileHandle, multiSupport: multiSupport)

    }
    
    /// Return all messages. Load the entire file into memory.
    public static func getMessages(fileHandle: FileHandle, multiSupport: Bool) throws -> [GribMessage] {
        let c = getContext(multiSupport: multiSupport)
        let fn: UnsafeMutablePointer<FILE>! = fdopen(dup(fileHandle.fileDescriptor), "r")
        defer { fclose(fn) }
        
        var messages = [GribMessage]()
        while true {
            var error: Int32 = 0
            guard let h = gribContextLock.withLock({ codes_handle_new_from_file(c, fn, PRODUCT_GRIB, &error) }) else {
                guard error == 0 else {
                    throw EccodesError.newFromFileFailed(error: error)
                }
                break
            }
            messages.append(try GribMessage(h: h))
        }
        return messages
    }
    
    /// Read one complete, single-field GRIB message without copying its input.
    /// Concurrent calls assume ecCodes was built with ENABLE_ECCODES_THREADS=ON.
    /// Keep the bytes alive and unchanged until the returned message is released.
    /// Use getMessages(memory:multiSupport:) for streams or multi-field GRIB2.
    public static func getMessage(memory: UnsafeRawBufferPointer) throws -> GribMessage {
        guard let base = memory.baseAddress, memory.count >= 20,
              memory.loadUnaligned(as: UInt32.self).bigEndian == 0x47524942 else {
            throw EccodesError.expectedSingleField
        }
        guard memory.loadUnaligned(fromByteOffset: memory.count - 4, as: UInt32.self).bigEndian == 0x37373737 else {
            throw EccodesError.invalidGribFileTrailingMessage7777IsMissing
        }
        switch memory[7] {
        case 1:
            // Standard GRIB1 stores its length in three octets before the edition.
            let length = memory.loadUnaligned(fromByteOffset: 4, as: UInt32.self).bigEndian >> 8
            guard length == memory.count else { throw EccodesError.expectedSingleField }
        case 2:
            try validateSingleField(memory)
        default:
            throw EccodesError.expectedSingleField
        }

        // This constructor neither toggles multi-field mode nor consumes pending
        // fields from the default context's shared memory reader.
        guard let handle = codes_handle_new_from_message(nil, base, memory.count) else {
            throw EccodesError.newFromMessageFailed
        }
        return try GribMessage(h: handle)
    }

    /// Skip payloads by length. A single GRIB2 field has sections 1–7 in order,
    /// with optional local-use section 2, followed immediately by the trailer.
    private static func validateSingleField(_ memory: UnsafeRawBufferPointer) throws {
        guard memory.loadUnaligned(fromByteOffset: 8, as: UInt64.self).bigEndian == memory.count else {
            throw EccodesError.expectedSingleField
        }
        let end = memory.count - 4
        var offset = 16
        for section in UInt8(1)...7 {
            guard end - offset >= 5 else { throw EccodesError.expectedSingleField }
            let number = memory[offset + 4]
            if section == 2 && number == 3 { continue }
            let length = Int(memory.loadUnaligned(fromByteOffset: offset, as: UInt32.self).bigEndian)
            guard number == section, length >= 5, length <= end - offset else {
                throw EccodesError.expectedSingleField
            }
            offset += length
        }
        guard offset == end else { throw EccodesError.expectedSingleField }
    }

    /// Read all messages from memory. Memory must not be freed until all messages have been consumed.
    /// The message will be copied as soon as a modification is needed. In practice, memory copy is very likely.
    public static func getMessages(memory: UnsafeRawBufferPointer, multiSupport: Bool) throws -> [GribMessage] {
        let c = gribContextLock.withLock {
            let c = grib_context_get_default()
            if multiSupport {
                codes_grib_multi_support_on(c)
            } else {
                codes_grib_multi_support_off(c)
            }
            return c
        }
        
        var messages = [GribMessage]()
        var length = memory.count
        var ptrs = UnsafeMutableRawPointer(mutating: memory.baseAddress)
        while true {
            var error: Int32 = 0
            guard let h = gribContextLock.withLock({ codes_grib_handle_new_from_multi_message(c, &ptrs, &length, &error) }) else {
                guard error == 0 else {
                    throw EccodesError.newFromMultiMessageFailed(error: error)
                }
                break
            }
            messages.append(try GribMessage(h: h))
        }
        return messages
    }
    
    /// Open a file and iterate all messages in an AsyncSequence. The async sequence is used for error propagation. No async IO takes place.
    public static func iterateMessages(fileName: String, multiSupport: Bool) throws(EccodesError) -> GribFileAsyncSequence {
        return try GribFileAsyncSequence(fileName: fileName, multiSupport: multiSupport)
    }
    
    /// Open a file and iterate all messages in an AsyncSequence. The async sequence is used for error propagation.
    public static func iterateMessages(memory: UnsafeRawBufferPointer, multiSupport: Bool) throws(EccodesError) -> GribMemoryAsyncSequence {
        return GribMemoryAsyncSequence(memory: memory, multiSupport: multiSupport)
    }
    
    /// Detect a range of bytes in a byte stream if there is a grib header and returns it
    /// Note: The required length to decode a GRIB message is not checked of the input buffer
    public static func seekGrib(memory: UnsafeRawBufferPointer) -> (offset: Int, length: Int)? {
        let search = "GRIB"
        guard let base = memory.baseAddress else {
            return nil
        }
        guard let offset = search.withCString({memory.firstRange(of: UnsafeRawBufferPointer(start: $0, count: strlen($0)))})?.lowerBound else {
            return nil
        }
        guard offset <= (1 << 40),
              offset + MemoryLayout<GribHeader>.size <= memory.count else {
            return nil
        }
        struct GribHeader {
            /// "GRIB"
            let magic: UInt32
            
            /// Should be zero
            let zero: UInt16
            
            /// 0 - for Meteorological Products, 2 for Land Surface Products, 10 - for Oceanographic Products
            let type: UInt8
            
            /// Version 1 and 2 supported
            let version: UInt8
            
            /// Endian needs to be swapped
            let length: UInt64
        }
        
        let header = base.advanced(by: offset).assumingMemoryBound(to: GribHeader.self)
        let length = header.pointee.length.bigEndian
        guard header.pointee.zero == 0,
              (1...2).contains(header.pointee.version),
              length <= (1 << 40) else {
            return nil
        }
        return (offset, Int(length))
    }
    
    static func getContext(multiSupport: Bool) -> OpaquePointer? {
        return gribContextLock.withLock {
            let c = grib_context_get_default()
            if multiSupport {
                codes_grib_multi_support_on(c)
            } else {
                codes_grib_multi_support_off(c)
            }
            return c
        }
    }
}

/// Async sequence to iterate over GRIB messages in a file
public struct GribFileAsyncSequence: AsyncSequence {
    let multiSupport: Bool
    let fileHandle: FileHandle
    
    public init(fileName: String, multiSupport: Bool) throws(EccodesError) {
        guard let fh = FileHandle(forReadingAtPath: fileName) else {
            throw EccodesError.cannotOpenFile(filename: fileName)
        }
        self.fileHandle = fh
        self.multiSupport = multiSupport
    }
    
    public class AsyncIterator: AsyncIteratorProtocol {
        let context: OpaquePointer?
        var fn: UnsafeMutablePointer<FILE>? = nil

        init(fileHandle: FileHandle, multiSupport: Bool) {
            /// Duplicate file descriptor, because `fclose` would close the fileHandle leading to double free
            self.fn = fdopen(dup(fileHandle.fileDescriptor), "r")
            context = SwiftEccodes.getContext(multiSupport: multiSupport)
        }

        public func next() async throws(EccodesError) -> GribMessage? {
            guard let fn else {
                return nil
            }
            var error: Int32 = 0
            guard let h = SwiftEccodes.gribContextLock.withLock({ codes_handle_new_from_file(context, fn, PRODUCT_GRIB, &error) }) else {
                guard error == 0 else {
                    throw EccodesError.newFromFileFailed(error: error)
                }
                fclose(fn)
                self.fn = nil
                return nil
            }
            return try GribMessage(h: h)
        }
        
        deinit {
            if let fn {
                fclose(fn)
                self.fn = nil
            }
        }
    }

    public func makeAsyncIterator() -> AsyncIterator {
        return AsyncIterator(fileHandle: fileHandle, multiSupport: multiSupport)
    }
}


/// Async sequence to iterate over GRIB messages in a memory region
public struct GribMemoryAsyncSequence: AsyncSequence, @unchecked Sendable {
    let memory: UnsafeRawBufferPointer
    let multiSupport: Bool
    
    public init(memory: UnsafeRawBufferPointer, multiSupport: Bool){
        self.memory = memory
        self.multiSupport = multiSupport
    }
    
    public struct AsyncIterator: AsyncIteratorProtocol {
        let context: OpaquePointer?
        var length: Int
        var memory: UnsafeMutableRawPointer?

        init(memory: UnsafeRawBufferPointer, multiSupport: Bool) {
            self.memory = UnsafeMutableRawPointer(mutating: memory.baseAddress)
            self.length = memory.count
            context = SwiftEccodes.getContext(multiSupport: multiSupport)
        }

        mutating public func next() async throws(EccodesError) -> GribMessage? {
            guard memory != nil else {
                return nil
            }
            var error: Int32 = 0
            guard let h = SwiftEccodes.gribContextLock.withLock({ codes_grib_handle_new_from_multi_message(context, &memory, &length, &error) }) else {
                guard error == 0 else {
                    throw EccodesError.newFromMultiMessageFailed(error: error)
                }
                memory = nil
                return nil
            }
            return try GribMessage(h: h)
        }
    }

    public func makeAsyncIterator() -> AsyncIterator {
        return AsyncIterator(memory: memory, multiSupport: multiSupport)
    }
}

/// Represent a GRIB message. Frees memory at release.
public final class GribMessage {
    let h: OpaquePointer
    
    init(h: OpaquePointer) throws(EccodesError) {
        guard grib_is_defined(h, "7777") == 1 else {
            codes_handle_delete(h)
            throw EccodesError.invalidGribFileTrailingMessage7777IsMissing
        }
        
        self.h = h
    }
    
    /// Iterate over grid cells, returning NaN for missing values.
    public func iterateCoordinatesAndValues() throws -> AnyIterator<(latitude: Double, longitude: Double, value: Double)> {
        // ecCodes unpacks the values when it creates the iterator.
        let previous = getLong(attribute: "bitmapPresent") == 1 ? try setMissingValueToNaN() : nil
        var error: Int32 = 0
        let iterator = codes_grib_iterator_new(h, 0, &error).map(CoordinateIterator.init)
        try restoreMissingValue(previous)
        guard error == CODES_SUCCESS, let iterator else {
            throw EccodesError.cannotGetData
        }
        return AnyIterator(iterator)
    }

    private final class CoordinateIterator: IteratorProtocol {
        private let iterator: OpaquePointer

        init(_ iterator: OpaquePointer) {
            self.iterator = iterator
        }

        deinit {
            codes_grib_iterator_delete(iterator)
        }

        func next() -> (latitude: Double, longitude: Double, value: Double)? {
            var lat = 0.0, lon = 0.0, value = 0.0
            guard codes_grib_iterator_next(iterator, &lat, &lon, &value) != 0 else { return nil }
            return (lat, lon, value)
        }
    }

    /// Decode grid values in single precision, with NaN for bitmap-masked cells.
    public func getFloat() throws -> [Float] {
        var values = [Float]()
        try loadFloat(into: &values)
        return values
    }

    /// Reuse an existing grid when its size matches. Otherwise replace it without
    /// zero-filling a buffer that ecCodes will overwrite in full.
    public func loadFloat(into values: inout [Float]) throws {
        let count = try getSize(of: "values")
        if count == 0 {
            values.removeAll(keepingCapacity: true)
        } else if values.count == count {
            try values.withUnsafeMutableBufferPointer { try decodeFloat($0) }
        } else {
            values = try [Float](unsafeUninitializedCapacity: count) { buffer, initialized in
                try decodeFloat(buffer)
                initialized = count
            }
        }
    }

    /// Restore the returned sentinel before checking the ecCodes decode status.
    private func setMissingValueToNaN() throws -> Double {
        var previous = 0.0
        guard codes_get_double(h, "missingValue", &previous) == CODES_SUCCESS,
              codes_set_double(h, "missingValue", .nan) == CODES_SUCCESS else {
            throw EccodesError.cannotGetData
        }
        return previous
    }

    private func restoreMissingValue(_ previous: Double?) throws {
        guard let previous else { return }
        guard codes_set_double(h, "missingValue", previous) == CODES_SUCCESS else {
            throw EccodesError.cannotGetData
        }
    }

    private func prepareValues(count: Int) throws -> (bitmap: PackedBitmap?, previous: Double?) {
        guard getLong(attribute: "bitmapPresent") == 1 else { return (nil, nil) }
        if let bitmap = try packedBitmap(count: count) {
            return (bitmap, nil)
        }
        return (nil, try setMissingValueToNaN())
    }

    /// Templates 5.0 (simple) and 5.42 (CCSDS) encode the present cells in
    /// grid order. Leave other packing schemes and inherited bitmaps to ecCodes.
    private func packedBitmap(count: Int) throws -> PackedBitmap? {
        guard getLong(attribute: "bitMapIndicator") == 0,
              getLong(attribute: "edition") == 2,
              let template = getLong(attribute: "dataRepresentationTemplateNumber"),
              template == 0 || template == 42,
              let offset = getLong(attribute: "offsetSection6"),
              let length = getLong(attribute: "section6Length"),
              length == 6 + (count + 7) / 8 else { return nil }
        let codedCount = try getSize(of: "codedValues")
        guard codedCount >= 0, codedCount <= count else { throw EccodesError.cannotGetData }
        // An all-missing field may have no coded payload at all.
        guard codedCount > 0 else { return nil }
        return PackedBitmap(offset: offset, length: length, codedCount: codedCount)
    }

    private struct PackedBitmap {
        let offset: Int
        let length: Int
        let codedCount: Int

        func expand<T: BinaryFloatingPoint>(_ buffer: UnsafeMutableBufferPointer<T>, handle: OpaquePointer) throws {
            var message: UnsafeRawPointer?
            var size = 0
            guard codes_get_message(handle, &message, &size) == CODES_SUCCESS,
                  let message, let values = buffer.baseAddress,
                  offset >= 0, offset <= size, length <= size - offset else {
                throw EccodesError.cannotGetData
            }
            // Section 6 starts with a four-byte length, section number and indicator.
            let section = message.advanced(by: offset).assumingMemoryBound(to: UInt8.self)
            guard section[4] == 6, section[5] == 0 else { throw EccodesError.cannotGetData }
            let bits = section.advanced(by: 6)
            // Expand backwards in place. The compact source always precedes or
            // overlaps its destination, so each byte can move up to eight cells.
            var source = codedCount
            var end = buffer.count
            while end > 0 {
                let start = (end - 1) & ~7
                let mask = bits[start / 8]
                if mask == 0 {
                    values.advanced(by: start).initialize(repeating: .nan, count: end - start)
                } else if mask == 0xff && end - start == 8 {
                    guard source >= 8 else { throw EccodesError.cannotGetData }
                    source -= 8
                    values.advanced(by: start).update(from: values.advanced(by: source), count: 8)
                } else {
                    // The first grid point is the high bit. Ignore final padding.
                    for i in stride(from: end - 1, through: start, by: -1) {
                        if mask & (0x80 >> (i - start)) == 0 {
                            values[i] = .nan
                        } else {
                            guard source > 0 else { throw EccodesError.cannotGetData }
                            source -= 1
                            values[i] = values[source]
                        }
                    }
                }
                end = start
            }
            guard source == 0 else { throw EccodesError.cannotGetData }
        }
    }

    private func decodeFloat(_ buffer: UnsafeMutableBufferPointer<Float>) throws {
        let (bitmap, previous) = try prepareValues(count: buffer.count)
        let expected = bitmap?.codedCount ?? buffer.count
        var count = expected
        let status = swift_eccodes_get_float_values(h, bitmap == nil ? "values" : "codedValues", buffer.baseAddress, &count)
        try restoreMissingValue(previous)
        // Some packing formats, including JPEG 2000, only implement Double.
        if status == CODES_NOT_IMPLEMENTED {
            let doubles = try getDouble()
            guard doubles.count == buffer.count else { throw EccodesError.cannotGetData }
            for i in doubles.indices {
                buffer[i] = Float(doubles[i])
            }
            return
        }
        guard status == CODES_SUCCESS, count == expected else { throw EccodesError.cannotGetData }
        try bitmap?.expand(buffer, handle: h)
    }

    /// Decode grid values in double precision, with NaN for bitmap-masked cells.
    public func getDouble() throws -> [Double] {
        let count = try getSize(of: "values")
        guard count > 0 else { return [] }
        return try [Double](unsafeUninitializedCapacity: count) { buffer, initialized in
            let (bitmap, previous) = try prepareValues(count: count)
            let expected = bitmap?.codedCount ?? count
            var size = expected
            let status = codes_get_double_array(h, bitmap == nil ? "values" : "codedValues", buffer.baseAddress, &size)
            try restoreMissingValue(previous)
            guard status == CODES_SUCCESS, size == expected else { throw EccodesError.cannotGetData }
            try bitmap?.expand(buffer, handle: h)
            initialized = count
        }
    }

    /// Read data as `Int` array
    public func getLong() throws -> [Int] {
        var size = try getSize(of: "values")
        
        return try [Int](unsafeUninitializedCapacity: size) { buffer, initializedCount in
            guard codes_get_long_array(h, "values", buffer.baseAddress, &size) == 0 else {
                throw EccodesError.cannotGetData
            }
            initializedCount += size
        }
    }
    
    /// Get a number of elements of an encoded array.
    public func getSize(of key: String) throws -> Int {
        var size = 0
        guard codes_get_size(h, key, &size) == 0 else {
            throw EccodesError.cannotGetData
        }
        return size
    }
    
    /// Get a single attribute. E.g. `name`, `Ni` or `Nj`
    public func get(attribute: String) -> String? {
        var length = 0
        guard grib_get_length(h, attribute, &length) == 0 else {
            return nil
        }
        return String(unsafeUninitializedCapacity: length) { buffer in
            guard codes_get_string(h, attribute, buffer.baseAddress, &length) == 0 else {
                fatalError()
            }
            if buffer[length-1] == 0 {
                // ignore zero terminator
                return length-1
            }
            return length
        }
    }
    
    /// Get a single attribute as integer, E.g. `message.getLong(attribute: "parameterNumber")` return 192
    public func getLong(attribute: String) -> Int? {
        var value = Int(0)
        guard codes_get_long(h, attribute, &value) == 0 else {
            return nil
        }
        return value
    }
    
    /// Itterate through all attributes in a given namespace as key value string tuples
    public func iterate(namespace: EccodesNamespace) -> AnyIterator<(key: String, value: String)> {
        guard let kiter  = codes_keys_iterator_new(h, UInt(CODES_KEYS_ITERATOR_ALL_KEYS | CODES_KEYS_ITERATOR_SKIP_DUPLICATES), namespace.rawValue) else {
            fatalError()
        }

        return AnyIterator {
            guard codes_keys_iterator_next(kiter) == 1 else {
                codes_keys_iterator_delete(kiter)
                return nil
            }
            guard let attribute = codes_keys_iterator_get_name(kiter) else {
                return nil
            }
            let key = String(cString: attribute)
            var length = 0
            guard grib_get_length(self.h, attribute, &length) == 0 else {
                return nil
            }
            guard length > 0, key != "bitmap" else {
                return (key, "")
            }
            let value = String(unsafeUninitializedCapacity: length) { buffer in
                guard codes_keys_iterator_get_string(kiter, buffer.baseAddress, &length) == 0 else {
                    fatalError()
                }
                if buffer[length-1] == 0 {
                    // ignore zero terminator
                    return length-1
                }
                return length
            }
            return (key, value)
        }
    }
    
    deinit {
        codes_handle_delete(h)
    }
}
