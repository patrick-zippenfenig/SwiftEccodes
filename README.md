# SwiftEccodes

A *very* basic library to read GRIB files in Swift. This library is a wrapper for [eccodes](https://github.com/ecmwf/eccodes).


## Usage
Install eccodes via `brew install eccodes` or `apt install libeccodes-dev`

Add `SwiftEccodes` as a dependency to your `Package.swift`

```swift
  dependencies: [
    .package(url: "https://github.com/patrick-zippenfenig/SwiftEccodes.git", from: "1.0.0")
  ],
  targets: [
    .target(name: "MyApp", dependencies: [
      .product(name: "SwiftEccodes", package: "SwiftEccodes"),
    ])
  ]
```

Read GRIB messages and data from files:

```swift
import SwiftEccodes

let messages = try SwiftEccodes.getMessages(fileName: "test.grib", multiSupport: true)
for message in messages {
    message.iterate(namespace: .ls).forEach({
        print($0)
    })
    print(message.get(attribute: "name")!)
    let data = try message.getDouble()
    print(data[0..<10])
}
```

For single-precision grids, use `try message.getFloat()` or reuse a buffer across messages of the same size.

```swift
var values = [Float]()
for message in messages {
    try message.loadFloat(into: &values)
    print(values.prefix(10))
}
```

Both methods return `Float.nan` for cells marked missing by the bitmap. They decode directly to Float when supported by the installed ecCodes library and packing format. Otherwise they convert from Double. Single-precision unpacking can round differently from converting a Double result.

For one complete single-field GRIB message, use `getMessage(memory:)`. It borrows the input bytes and bypasses the shared multi-field reader. Keep the message and its iterators inside `withUnsafeBytes`. Decoded arrays can outlive the input. Concurrent calls assume ecCodes was built with `-DENABLE_ECCODES_THREADS=ON`.

```swift
let values = try data.withUnsafeBytes { bytes in
    try SwiftEccodes.getMessage(memory: bytes).getFloat()
}
```

Use the following API for concatenated messages, multi-field GRIB2, or GRIB1 with extended lengths:

```swift
import SwiftEccodes

let data = try Data(contentsOf: URL(fileURLWithPath: "test.grib"))
try data.withUnsafeBytes { ptr in
    let messages = try SwiftEccodes.getMessages(memory: ptr, multiSupport: true)
    for message in messages {
        message.iterate(namespace: .ls).forEach({
            print($0)
        })
        message.iterate(namespace: .geography).forEach({
            print($0)
        })
        print(message.get(attribute: "name")!)
        let data = try message.getDouble()
        print(data.count)
        print(data[0..<10])
    }
}
```

