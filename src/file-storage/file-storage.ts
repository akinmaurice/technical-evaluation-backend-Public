import { ReadStream } from 'node:fs';
import type { ReadableStream } from 'node:stream/web';
import { Readable } from 'node:stream';
import pLimit from 'p-limit';
import { inject, injectable } from 'tsyringe';
import { createHash } from 'node:crypto';
import { computeChecksum } from './helpers';

import { StorageBackend } from './storage-backend/storage-backend';
import { StorageBackendToken } from '../ioc-tokens';

export interface FileStorage {
    /**
     * Upload file should handle a web standards ReadableStream and put the file into the storage backend.
     *
     * Chunk size is a parameter that should be used to determine the size of "chunks" of the file to store in
     * the storagebackend.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        _parallel?: number
    ): Promise<void>;

    /**
     * Download file should return the full file that was uploaded by the given `fileName` as a Buffer.
     *
     * Note: parallel is a "bonus" feature that should control the number of parallel requests made to the
     * storage backend
     */
    downloadFile(fileName: string, _parallel?: number): Promise<Buffer>;

    /**
     * List uploaded files is primarily used in unit tests and would be a method for debugging. Therefore, it
     * does not need to be highly performant (for example might use `SCAN` or `KEYS` with a redis implementation).
     */
    listUploadedFiles(): Promise<string[]>;
}

@injectable()
export class AppFileStorage implements FileStorage {
    constructor(@inject(StorageBackendToken) private backend: StorageBackend) {}

    public async uploadFile(
        fileStream: ReadableStream<Uint8Array> | ReadStream,
        fileName: string,
        chunkSize: number,
        parallel: number = 4
    ): Promise<void> {
        const activeUploads: Promise<void>[] = [];
        const limit = pLimit(parallel);
        const hash = createHash('sha1');
        const nodeStream = Readable.from(fileStream);
        let chunkIndex = 0;
        let currentBuffer = Buffer.alloc(0);

        for await (const data of nodeStream) {
            hash.update(data);
            currentBuffer = Buffer.concat([currentBuffer, data]);

            while (currentBuffer.length >= chunkSize) {
                const toUpload = currentBuffer.subarray(0, chunkSize);
                await this.backend.set(`${fileName}:chunk:${chunkIndex++}`, toUpload);
                currentBuffer = currentBuffer.subarray(chunkSize);
            }
        }

        if (currentBuffer.length > 0) {
            const index = chunkIndex++;
            activeUploads.push(limit(() => this.backend.set(`${fileName}:chunk:${index}`, currentBuffer)));
        }
        await Promise.all(activeUploads);
        const finalHash = hash.digest('hex');
        await this.backend.set(
            `${fileName}:meta`,
            JSON.stringify({
                totalChunks: chunkIndex,
                checksum: finalHash,
            })
        );
    }

    public async downloadFile(fileName: string): Promise<Buffer> {
        const metaRaw = await this.backend.get(`${fileName}:meta`);
        if (!metaRaw) throw new Error(`File ${fileName} not found`);
        const { totalChunks, checksum } = JSON.parse(metaRaw);

        const chunkPromises = Array.from({ length: totalChunks }, (_, i) =>
            this.backend.getBuffer(`${fileName}:chunk:${i}`)
        );

        const buffers = await Promise.all(chunkPromises);
        const finalFile = Buffer.concat(buffers as Buffer[]);
        const actualHash = computeChecksum(finalFile);
        if (actualHash !== checksum) throw new Error('Integrity mismatch');

        return finalFile;
    }

    public async listUploadedFiles(): Promise<string[]> {
        const keys = await this.backend.keys('*:meta');
        return keys.map((k) => k.replace(':meta', ''));
    }
}
