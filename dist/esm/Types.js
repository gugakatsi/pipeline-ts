export class SimpleRegistry {
    constructor() {
        this.registry = {};
    }
    add(key, entry) { this.registry[key] = entry; }
    remove(key) { delete this.registry[key]; }
    getFromRegistry(key) { return this.registry[key]; }
}
//# sourceMappingURL=Types.js.map