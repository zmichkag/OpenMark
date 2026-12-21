// Command winbuild adds VERSIONINFO to the Windows amd64 gateway build.
package main

import (
	"bytes"
	"debug/pe"
	"encoding/binary"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"unicode/utf16"
)

func main() {
	if len(os.Args) < 6 {
		log.Fatal("usage: winbuild version product vendor filename [go build arguments...]")
	}
	if err := build(); err != nil {
		log.Fatal(err)
	}
}

func build() error {
	const path = "cmd/gateway/version_windows_amd64.syso"
	data := object(versionInfo(os.Args[1], os.Args[2], os.Args[3], os.Args[4]))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer os.Remove(path)
	_, err = f.Write(data)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	cmd := exec.Command(filepath.Join(runtime.GOROOT(), "bin", "go"), append([]string{"build"}, os.Args[5:]...)...)
	cmd.Env = append(os.Environ(), "GOOS=windows", "GOARCH=amd64")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func encode(values ...any) []byte {
	var b bytes.Buffer
	for _, v := range values {
		if err := binary.Write(&b, binary.LittleEndian, v); err != nil {
			panic(err)
		}
	}
	return b.Bytes()
}

func wide(s string) []byte { return encode(utf16.Encode([]rune(s + "\x00"))) }

// VERSIONINFO children start on DWORD boundaries. Text lengths count UTF-16 units.
func block(key string, kind uint16, value []byte, children ...[]byte) []byte {
	n := len(value)
	if kind == 1 {
		n /= 2
	}
	buf := encode([3]uint16{0, uint16(n), kind}, wide(key))
	for _, part := range append([][]byte{value}, children...) {
		for len(buf)%4 != 0 {
			buf = append(buf, 0)
		}
		buf = append(buf, part...)
	}
	binary.LittleEndian.PutUint16(buf, uint16(len(buf)))
	return buf
}

func versionInfo(version, product, vendor, filename string) []byte {
	// Use the git describe distance as the fourth numeric component.
	var parts [4]uint32
	if m := regexp.MustCompile(`^v?(\d+)\.(\d+)\.(\d+)`).FindStringSubmatch(version); m != nil {
		for i, s := range m[1:] {
			parts[i] = component(s)
		}
	}
	if m := regexp.MustCompile(`-(\d+)-g[0-9a-f]+(-|$)`).FindStringSubmatch(version); m != nil {
		parts[3] = component(m[1])
	}
	ms, ls := parts[0]<<16|parts[1], parts[2]<<16|parts[3]
	fixed := encode([]uint32{0xfeef04bd, 0x10000, ms, ls, ms, ls, 0x3f, 0, 0x40004, 1, 0, 0, 0})
	field := func(k, v string) []byte { return block(k, 1, wide(v)) }
	table := block("041904B0", 1, nil,
		field("ProductName", product), field("InternalName", product),
		field("FileVersion", version), field("ProductVersion", version),
		field("CompanyName", vendor), field("Author", vendor),
		field("Comments", "Автор: "+vendor),
		field("FileDescription", product+" — сервис маркировки и управления печатью"),
		field("OriginalFilename", filename))
	return block("VS_VERSION_INFO", 0, fixed,
		block("StringFileInfo", 1, nil, table),
		block("VarFileInfo", 1, nil, block("Translation", 0, encode([2]uint16{0x419, 1200}))))
}

func component(s string) uint32 {
	n, err := strconv.ParseUint(s, 10, 16)
	if err != nil {
		log.Fatal(fmt.Errorf("Windows version component: %w", err))
	}
	return uint32(n)
}

// Single-section COFF object. The linker relocates the resource data RVA.
func object(info []byte) []byte {
	name := [8]byte{'.', 'r', 's', 'r', 'c'}
	const directory = 1 << 31
	const dataOffset = 3 * 24
	resource := encode([]uint32{
		0, 0, 0, 1 << 16, 16, directory | 24, // RT_VERSION
		0, 0, 0, 1 << 16, 1, directory | 48, // resource ID 1
		0, 0, 0, 1 << 16, 0x419, dataOffset, // Russian
		dataOffset + 16, uint32(len(info)), 0, 0,
	}, info)
	header := pe.FileHeader{Machine: pe.IMAGE_FILE_MACHINE_AMD64, NumberOfSections: 1, NumberOfSymbols: 1}
	section := pe.SectionHeader32{Name: name, SizeOfRawData: uint32(len(resource)),
		Characteristics: pe.IMAGE_SCN_CNT_INITIALIZED_DATA | pe.IMAGE_SCN_MEM_READ, NumberOfRelocations: 1}
	section.PointerToRawData = uint32(binary.Size(header) + binary.Size(section))
	section.PointerToRelocations = section.PointerToRawData + section.SizeOfRawData
	reloc := pe.Reloc{VirtualAddress: dataOffset, Type: 3} // IMAGE_REL_AMD64_ADDR32NB
	header.PointerToSymbolTable = section.PointerToRelocations + uint32(binary.Size(reloc))
	symbol := pe.COFFSymbol{Name: name, SectionNumber: 1, StorageClass: 3}
	return encode(header, section, resource, reloc, symbol, uint32(4))
}
