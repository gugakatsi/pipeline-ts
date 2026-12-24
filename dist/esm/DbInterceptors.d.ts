export declare function dbProgressInterceptor(repo: any): {
    type: string;
    key: string;
    fn: (memory: any, runObj: any, meta: {
        row: number;
        col: number;
    }) => Promise<any>;
};
export declare function dbCompletionInterceptor(repo: any): {
    type: string;
    key: string;
    fn: (memory: any) => Promise<any>;
};
export declare function dbErrorInterceptor(repo: any): {
    type: string;
    key: string;
    fn: (memory: any) => Promise<never>;
};
//# sourceMappingURL=DbInterceptors.d.ts.map