"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.SimpleRegistry = void 0;
class SimpleRegistry {
    constructor() {
        this.registry = {};
    }
    add(key, entry) { this.registry[key] = entry; }
    remove(key) { delete this.registry[key]; }
    getFromRegistry(key) { return this.registry[key]; }
}
exports.SimpleRegistry = SimpleRegistry;
//# sourceMappingURL=Types.js.map